"""Shared RESP3 Streams and Lua script queue backend and durable queue store primitives."""

import functools
import hashlib
import inspect
import logging
import math
import time
import urllib.parse
import uuid
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, ClassVar, Protocol, cast, runtime_checkable

import msgspec

from vertebra._vertebra import DatabaseError
from vertebra.db.driver.capabilities import QueueHeartbeatResult
from vertebra.db.driver.resp_queue import (
    AsyncRESPQueueStore,
    RESPQueueStoreBase,
    SyncRESPQueueStore,
)
from vertebra.framework.queues.backends.core import NackMixin
from vertebra.framework.queues.base import (
    TERMINAL_STATUSES,
    CronLease,
    DeadLetterEntry,
    QueueBackendSettings,
    QueueConfig,
    TaskEnvelope,
    TaskLane,
    TaskRecord,
    TaskResultRecord,
    make_claim_id,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping

__all__ = (
    "REDIS_QUEUE_DIALECT",
    "VALKEY_QUEUE_DIALECT",
    "AsyncRESPQueueStore",
    "AsyncRESPStreamClient",
    "RESPQueueDialect",
    "RESPQueueStoreBase",
    "RESPStreamQueueBackend",
    "SyncRESPQueueStore",
    "SyncRESPStreamClient",
)

logger = logging.getLogger(__name__)
_ENTRY_LOCATION_CACHE_LIMIT = 8192
_XRANGE_SCAN_CHUNK = 500


class RESPQueueDialect(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Dialect descriptor parameterizing RESP stream queue URL validation and client loading."""

    name: str
    backend_name: str
    alternative_backend: str
    allowed_schemes: tuple[str, ...]
    rejected_schemes: tuple[str, ...]
    default_key_prefix: str = "vtb:queue"
    driver_module: str
    extra_package: str
    extra_name: str
    async_client_attr: str
    sync_client_attr: str


REDIS_QUEUE_DIALECT = RESPQueueDialect(
    name="redis",
    backend_name="RedisQueueBackend",
    alternative_backend="ValkeyQueueBackend",
    allowed_schemes=("redis", "rediss", "unix"),
    rejected_schemes=("valkey", "valkeys"),
    default_key_prefix="vtb:queue",
    driver_module="vertebra.db.adapters.redis._native",
    extra_package="vertebra-core[redis]",
    extra_name="redis",
    async_client_attr="AsyncRedisClient",
    sync_client_attr="SyncRedisClient",
)

VALKEY_QUEUE_DIALECT = RESPQueueDialect(
    name="valkey",
    backend_name="ValkeyQueueBackend",
    alternative_backend="RedisQueueBackend",
    allowed_schemes=("valkey", "valkeys", "unix"),
    rejected_schemes=("redis", "rediss"),
    default_key_prefix="vtb:queue",
    driver_module="vertebra.db.adapters.valkey._native",
    extra_package="vertebra-core[valkey]",
    extra_name="valkey",
    async_client_attr="AsyncValkeyClient",
    sync_client_attr="SyncValkeyClient",
)


@runtime_checkable
class AsyncRESPStreamClient(Protocol):
    """Protocol covering the subset of async RESP commands required by RESPStreamQueueBackend."""

    async def xgroup_create(
        self,
        stream: str,
        group: str,
        id: str = "$",
        mkstream: bool = False,
    ) -> Any:
        """Create consumer group on stream."""
        ...

    async def xadd(
        self,
        stream: str,
        fields: "Mapping[str, Any]",
        id: str = "*",
        maxlen: int | None = None,
        approximate: bool = True,
    ) -> str:
        """Append entry to stream."""
        ...

    async def xreadgroup(
        self,
        group: str,
        consumer: str,
        streams: "Mapping[str, str]",
        count: int | None = None,
        block: int | None = None,
    ) -> list[Any]:
        """Read entries from streams via consumer group."""
        ...

    async def xack(self, stream: str, group: str, *ids: str) -> int:
        """Acknowledge processed stream entries."""
        ...

    async def xautoclaim(
        self,
        stream: str,
        group: str,
        consumer: str,
        min_idle_time: int,
        start_id: str = "0-0",
        count: int | None = None,
    ) -> tuple[str, list[tuple[str, dict[str, Any]]], list[str]]:
        """Reclaim pending entries exceeding idle time."""
        ...

    async def xrange(
        self,
        stream: str,
        min: str = "-",
        max: str = "+",
        count: int | None = None,
    ) -> list[tuple[str, dict[str, Any]]]:
        """Read range of stream entries."""
        ...

    async def xdel(self, stream: str, *ids: str) -> int:
        """Delete stream entries by ID."""
        ...

    async def zadd(self, key: str, mapping: "Mapping[str, float]") -> int:
        """Add members to sorted set."""
        ...

    async def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> Any:
        """Evaluate Lua script."""
        ...

    async def set(
        self,
        key: str,
        value: str,
        nx: bool = False,
        px: int | None = None,
    ) -> Any:
        """Set key with optional NX and PX options."""
        ...

    async def get(self, key: str) -> str | bytes | None:
        """Get string or byte value by key."""
        ...

    async def aclose(self) -> None:
        """Close client connection."""
        ...


@runtime_checkable
class SyncRESPStreamClient(Protocol):
    """Protocol covering the synchronous subset of RESP commands required by RESPStreamQueueBackend."""

    def xadd(
        self,
        stream: str,
        fields: "Mapping[str, Any]",
        id: str = "*",
        maxlen: int | None = None,
        approximate: bool = True,
    ) -> str:
        """Append entry to stream."""
        ...

    def zadd(self, key: str, mapping: "Mapping[str, float]") -> int:
        """Add members to sorted set."""
        ...

    def set(
        self,
        key: str,
        value: str,
        nx: bool = False,
        px: int | None = None,
    ) -> Any:
        """Set key with optional NX and PX options."""
        ...

    def get(self, key: str) -> str | bytes | None:
        """Get string or byte value by key."""
        ...

    def publish(self, channel: str, message: Any) -> int:
        """Publish message to channel."""
        ...

    def close(self) -> None:
        """Close client connection."""
        ...


@runtime_checkable
class _EvalShaCapable(Protocol):
    async def evalsha(self, sha: str, numkeys: int, *keys_and_args: Any) -> Any: ...


@runtime_checkable
class _ScriptLoadCapable(Protocol):
    async def script_load(self, script: str) -> Any: ...


@runtime_checkable
class _AckCleanupCapable(Protocol):
    async def ack_cleanup(self, stream: str, entry_id: str, cancel_key: str) -> None: ...


@runtime_checkable
class _PipelineCommandsCapable(Protocol):
    async def pipeline_commands(self, commands: Sequence[list[str]]) -> list[Any] | None: ...


@runtime_checkable
class _PipelineCapable(Protocol):
    def pipeline(self) -> Any: ...


@runtime_checkable
class _StreamDeletePipeline(Protocol):
    def xdel(self, stream: str, *ids: str) -> Any: ...
    def delete(self, *keys: str) -> Any: ...
    async def execute(self) -> Any: ...


@runtime_checkable
class _CommandResultsPipeline(Protocol):
    def execute_command(self, args: list[str]) -> Any: ...
    async def results(self) -> Any: ...


class RESPStreamQueueBackend(NackMixin):
    """Shared distributed task queue backend powered by RESP3 Streams and Sorted Sets."""

    __slots__ = (
        "_caps_client",
        "_claim_id",
        "_client",
        "_config",
        "_consumer_group",
        "_created_groups",
        "_default_lane",
        "_delete_fn",
        "_dlq_max_len",
        "_entry_locations",
        "_has_ack_cleanup",
        "_has_evalsha",
        "_has_pipeline",
        "_has_pipeline_commands",
        "_has_script_load",
        "_has_xclaim",
        "_last_autoclaim_at",
        "_last_promote_at",
        "_next_scheduled_due",
        "_notification_source",
        "_prefix",
        "_script_shas",
        "_store",
        "_store_cancel_claimed",
        "_store_is_resp",
        "_store_renew_claims",
        "_store_request_cancel",
        "_sync_client",
        "_sync_notification_source",
        "_visibility_timeout_seconds",
    )

    _DIALECT: ClassVar[RESPQueueDialect]

    def __init__(
        self,
        config: QueueConfig | QueueBackendSettings | None = None,
        *,
        client: AsyncRESPStreamClient | None = None,
        sync_client: SyncRESPStreamClient | None = None,
        notification_source: Any = None,
        sync_notification_source: Any = None,
    ) -> None:
        """Bind the queue backend to RESP Streams clients and notification sources."""
        if client is None:
            ensure_module(
                self._DIALECT.driver_module,
                package=self._DIALECT.extra_package,
                extra=self._DIALECT.extra_name,
            )
        self._config = config or QueueConfig()
        self._claim_id = make_claim_id(self._config.consumer_name)
        self._prefix = getattr(self._config, "stream_prefix", self._DIALECT.default_key_prefix)
        self._consumer_group: str = getattr(self._config, "consumer_group", "vertebra-workers")
        self._default_lane: str = str(getattr(self._config, "default_lane", "io"))
        self._visibility_timeout_seconds: float = float(getattr(self._config, "visibility_timeout_seconds", 60.0))
        self._dlq_max_len: int = int(getattr(self._config, "dlq_max_len", 10_000) or 0)
        store = getattr(self._config, "store", None)
        self._store: Any = store
        self._store_is_resp: bool = isinstance(store, RESPQueueStoreBase)
        renew_fn: Any = getattr(store, "renew_claims", None) if self._store_is_resp else None
        self._store_renew_claims: Callable[..., Any] | None = renew_fn if callable(renew_fn) else None
        req_cancel_fn: Any = getattr(store, "request_cancel", None) if self._store_is_resp else None
        self._store_request_cancel: Callable[..., Any] | None = req_cancel_fn if callable(req_cancel_fn) else None
        cancel_claimed_fn: Any = getattr(store, "cancel_claimed", None) if self._store_is_resp else None
        self._store_cancel_claimed: Callable[..., Any] | None = (
            cancel_claimed_fn if callable(cancel_claimed_fn) else None
        )
        self._notification_source = notification_source
        self._sync_notification_source = sync_notification_source
        self._client: AsyncRESPStreamClient = client if client is not None else self._build_client(self._config)
        self._sync_client: SyncRESPStreamClient | None = sync_client
        self._entry_locations: dict[str, tuple[str, str]] = {}
        self._created_groups: set[tuple[str, str]] = set()
        self._last_promote_at: float = 0.0
        self._next_scheduled_due: float | None = None
        self._last_autoclaim_at: dict[str, float] = {}
        self._script_shas: dict[str, str] = {}
        self._caps_client: Any = None
        self._cache_client_caps(self._client)

    @property
    def claim_id(self) -> str:
        """Unique per-instance consumer identifier used in stream group claims."""
        return self._claim_id

    @property
    def client(self) -> AsyncRESPStreamClient:
        """Active asynchronous RESP stream client."""
        return self._client

    @property
    def sync_client(self) -> SyncRESPStreamClient:
        """Active synchronous RESP stream client, lazily initialized on demand."""
        return self._get_sync_client()

    @property
    def notification_source(self) -> Any:
        """Active asynchronous queue wakeup notification source, if configured."""
        return self._notification_source

    @property
    def sync_notification_source(self) -> Any:
        """Active synchronous queue wakeup notification source, if configured."""
        return self._sync_notification_source

    def enqueue_sync(self, envelope: TaskEnvelope) -> TaskEnvelope:
        """Synchronously enqueue task into delayed ZSET or target lane stream."""
        now = time.time()
        encoded_str = encode_json_bytes(envelope).decode("utf-8")
        sync_cli = self._get_sync_client()

        if envelope.scheduled_at is not None and envelope.scheduled_at > now:
            scheduled_key = f"{self._prefix}:scheduled"
            sync_cli.zadd(scheduled_key, {encoded_str: envelope.scheduled_at})
            self._record_scheduled_due(envelope.scheduled_at)
            return envelope

        stream_key = f"{self._prefix}:lane:{envelope.lane}"
        entry_id = sync_cli.xadd(
            stream_key,
            {
                "payload": encoded_str,
                "lane": envelope.lane,
                "task_name": envelope.task_name,
            },
        )
        if self._sync_notification_source is not None:
            try:
                self._sync_notification_source.publish("vertebra_queue_wakeup", envelope.lane)
            except DatabaseError as exc:
                logger.warning(
                    "Failed to publish queue wakeup notification for lane %s: %s",
                    envelope.lane,
                    exc,
                )

        return msgspec.structs.replace(envelope, receipt_handle=entry_id)

    async def enqueue(self, envelope: TaskEnvelope) -> TaskEnvelope:
        """Enqueue task into delayed ZSET or target lane stream."""
        now = time.time()
        encoded_str = encode_json_bytes(envelope).decode("utf-8")

        if envelope.scheduled_at is not None and envelope.scheduled_at > now:
            scheduled_key = f"{self._prefix}:scheduled"
            await self._client.zadd(scheduled_key, {encoded_str: envelope.scheduled_at})
            self._record_scheduled_due(envelope.scheduled_at)
            return envelope

        stream_key = f"{self._prefix}:lane:{envelope.lane}"
        entry_id = await self._client.xadd(
            stream_key,
            {
                "payload": encoded_str,
                "lane": envelope.lane,
                "task_name": envelope.task_name,
            },
        )
        self._remember_entry(envelope.task_id, stream_key, entry_id)
        if self._notification_source is not None:
            try:
                await self._notification_source.publish("vertebra_queue_wakeup", envelope.lane)
            except DatabaseError as exc:
                logger.warning(
                    "Failed to publish queue wakeup notification for lane %s: %s",
                    envelope.lane,
                    exc,
                )

        return msgspec.structs.replace(envelope, receipt_handle=entry_id)

    def store_result(self, record: TaskResultRecord, *, ttl_seconds: float | None = 86400.0) -> None:
        """Synchronously persist task execution result."""
        key = f"{self._prefix}:result:{record.task_id}"
        payload = encode_json_bytes(record).decode("utf-8")
        px = max(1, int(ttl_seconds * 1000)) if ttl_seconds is not None else None
        self._get_sync_client().set(key, payload, px=px)

    async def astore_result(self, record: TaskResultRecord, *, ttl_seconds: float | None = 86400.0) -> None:
        """Asynchronously persist task execution result."""
        key = f"{self._prefix}:result:{record.task_id}"
        payload = encode_json_bytes(record).decode("utf-8")
        px = max(1, int(ttl_seconds * 1000)) if ttl_seconds is not None else None
        await self._client.set(key, payload, px=px)

    def get_result(self, task_id: str) -> TaskResultRecord | None:
        """Synchronously retrieve task execution result."""
        key = f"{self._prefix}:result:{task_id}"
        raw = self._get_sync_client().get(key)
        if raw is None:
            return None
        return decode_json(raw, type=TaskResultRecord)

    async def aget_result(self, task_id: str) -> TaskResultRecord | None:
        """Asynchronously retrieve task execution result."""
        key = f"{self._prefix}:result:{task_id}"
        raw = await self._client.get(key)
        if raw is None:
            return None
        return decode_json(raw, type=TaskResultRecord)

    async def dequeue(
        self,
        lanes: "Sequence[TaskLane]",
        *,
        batch_size: int = 1,
        timeout_seconds: float = 0.0,
    ) -> list[TaskEnvelope]:
        """Claim tasks across lanes using throttled XAUTOCLAIM visibility recovery then XREADGROUP."""
        interval = self._maintenance_interval()
        mono_now = time.monotonic()
        due_now = self._next_scheduled_due is not None and time.time() >= self._next_scheduled_due
        if self._last_promote_at == 0.0 or interval <= 0.0 or (mono_now - self._last_promote_at) >= interval or due_now:
            await self.promote_scheduled()
            self._last_promote_at = mono_now

        min_idle_ms = int(self._visibility_timeout_seconds * 1000)
        consumer_group = self._consumer_group
        client = self._client
        stream_keys = tuple(f"{self._prefix}:lane:{lane}" for lane in lanes)
        claimed: list[TaskEnvelope] = []

        for stream_key in stream_keys:
            if len(claimed) >= batch_size:
                break
            await self._ensure_group(stream_key, consumer_group)

            last_claim = self._last_autoclaim_at.get(stream_key, 0.0)
            if last_claim == 0.0 or interval <= 0.0 or (mono_now - last_claim) >= interval:
                remaining = batch_size - len(claimed)
                _, recovered_entries, _ = await self._retry_on_nogroup(
                    (stream_key,),
                    functools.partial(
                        client.xautoclaim,
                        stream_key,
                        consumer_group,
                        self._claim_id,
                        min_idle_ms,
                        count=remaining,
                    ),
                )
                self._last_autoclaim_at[stream_key] = mono_now
                for entry_id, fields in recovered_entries:
                    envelope = self._decode_envelope(fields, entry_id)
                    self._remember_entry(envelope.task_id, stream_key, entry_id)
                    reclaimed_env = msgspec.structs.replace(
                        envelope,
                        attempt=envelope.attempt + 1,
                        receipt_handle=entry_id,
                    )
                    claimed.append(reclaimed_env)

        if len(claimed) < batch_size:
            read_streams = dict.fromkeys(stream_keys, ">")
            block_ms = int(timeout_seconds * 1000) if timeout_seconds > 0 else None
            remaining = batch_size - len(claimed)
            read_results = await self._retry_on_nogroup(
                stream_keys,
                lambda: client.xreadgroup(
                    consumer_group,
                    self._claim_id,
                    read_streams,
                    count=remaining,
                    block=block_ms,
                ),
            )
            for stream_name, entries in read_results:
                resolved_stream = _decode_str(stream_name) if stream_name else ""
                for entry_id, fields in _decode_stream_entries(entries):
                    env = self._decode_envelope(fields, entry_id)
                    self._remember_entry(
                        env.task_id,
                        resolved_stream or f"{self._prefix}:lane:{env.lane}",
                        entry_id,
                    )
                    claimed.append(env)
                    if len(claimed) >= batch_size:
                        break
                if len(claimed) >= batch_size:
                    break

        return claimed

    async def ack(self, envelope: TaskEnvelope) -> bool:
        """Acknowledge completed stream entry via XACK and pipelined cleanup."""
        if not envelope.receipt_handle:
            return False
        consumer_group = self._consumer_group
        stream_key = f"{self._prefix}:lane:{envelope.lane}"
        acked = await self._client.xack(
            stream_key,
            consumer_group,
            envelope.receipt_handle,
        )
        if int(acked or 0) <= 0:
            return False
        await self._cleanup_acked_entry(stream_key, envelope.receipt_handle, envelope.task_id)
        self._forget_entry(envelope.task_id)
        return True

    async def release(
        self,
        envelope: TaskEnvelope,
        *,
        delay_seconds: float | None = None,
    ) -> bool:
        """Release a claimed stream entry back to ready or scheduled status without incrementing attempt."""
        if not envelope.receipt_handle:
            return False
        consumer_group = self._consumer_group
        stream_key = f"{self._prefix}:lane:{envelope.lane}"
        now = time.time()
        has_delay = delay_seconds is not None and delay_seconds > 0.0
        sched_at = now + delay_seconds if has_delay and delay_seconds is not None else None
        released_env = msgspec.structs.replace(
            envelope,
            scheduled_at=sched_at,
            receipt_handle=None,
        )
        released_payload = encode_json_bytes(released_env).decode("utf-8")
        scheduled_key = f"{self._prefix}:scheduled"
        dest_stream_key = f"{self._prefix}:lane:{released_env.lane}"
        cancel_key = self._cancel_key(envelope.task_id)
        dest_entry_id: str | None = None
        if has_delay and sched_at is not None:
            moved = await self._eval_lua(
                _ACK_AND_ZADD_LUA,
                3,
                stream_key,
                scheduled_key,
                cancel_key,
                consumer_group,
                envelope.receipt_handle,
                sched_at,
                released_payload,
            )
            if int(moved or 0) <= 0:
                return False
        else:
            raw_dest_id = await self._eval_lua(
                _ACK_AND_XADD_LUA,
                3,
                stream_key,
                dest_stream_key,
                cancel_key,
                consumer_group,
                envelope.receipt_handle,
                0,
                "payload",
                released_payload,
                "lane",
                released_env.lane,
                "task_name",
                released_env.task_name,
            )
            dest_entry_id = _decode_str(raw_dest_id) if raw_dest_id else None
            if not dest_entry_id:
                return False
        self._forget_entry(envelope.task_id)
        if has_delay and sched_at is not None:
            self._record_scheduled_due(sched_at)
        elif dest_entry_id is not None:
            self._remember_entry(released_env.task_id, dest_stream_key, dest_entry_id)
            await self._publish_wakeup(released_env.lane)
        return True

    async def heartbeat(
        self,
        envelope_or_ids: TaskEnvelope | Sequence[str],
        *,
        worker_id: str | None = None,
        lease_seconds: float | None = None,
    ) -> QueueHeartbeatResult:
        """Renew PEL ownership via XCLAIM, check cancel markers, and return a ``QueueHeartbeatResult``."""
        del worker_id
        if isinstance(envelope_or_ids, TaskEnvelope):
            task_ids: tuple[str, ...] = (envelope_or_ids.task_id,)
        elif isinstance(envelope_or_ids, str):
            task_ids = (envelope_or_ids,)
        else:
            task_ids = tuple(dict.fromkeys(str(tid) for tid in envelope_or_ids if tid))
        if not task_ids:
            return QueueHeartbeatResult()

        effective_lease = lease_seconds if lease_seconds is not None else self._visibility_timeout_seconds
        if isinstance(effective_lease, bool) or not math.isfinite(effective_lease) or effective_lease <= 0.0:
            msg = "lease_seconds must be > 0"
            raise ImproperConfigurationError(msg)

        if self._store_renew_claims is not None:
            res = self._store_renew_claims(task_ids, worker_id=self._claim_id, lease_seconds=effective_lease)
            if inspect.isawaitable(res):
                return cast("QueueHeartbeatResult", await res)
            return cast("QueueHeartbeatResult", res)

        client = self._ensure_client_caps()
        consumer_group = self._consumer_group
        if isinstance(envelope_or_ids, TaskEnvelope) and envelope_or_ids.receipt_handle:
            locations: dict[str, tuple[str, str]] = {
                envelope_or_ids.task_id: (
                    f"{self._prefix}:lane:{envelope_or_ids.lane}",
                    envelope_or_ids.receipt_handle,
                )
            }
        else:
            locations = await self._locate_entries(task_ids)

        touched: set[str] = set()
        missed: set[str] = set()
        cancel_requested: set[str] = set()
        pipelined_results: list[Any] | None = None
        if len(task_ids) > 1:
            commands: list[list[str]] = []
            for tid in task_ids:
                commands.append(["GET", self._cancel_key(tid)])
                loc = locations.get(tid)
                if loc is not None:
                    commands.append(["XCLAIM", loc[0], consumer_group, self._claim_id, "0", loc[1], "JUSTID"])
            if self._has_pipeline_commands:
                raw_results = await cast("_PipelineCommandsCapable", client).pipeline_commands(commands)
                if isinstance(raw_results, list | tuple) and len(raw_results) == len(commands):
                    pipelined_results = list(raw_results)
            elif self._has_pipeline:
                pipe = cast("_PipelineCapable", client).pipeline()
                if isinstance(pipe, _CommandResultsPipeline):
                    for command in commands:
                        pipe.execute_command(command)
                    raw_results = await pipe.results()
                    if isinstance(raw_results, list | tuple) and len(raw_results) == len(commands):
                        pipelined_results = list(raw_results)

        if pipelined_results is not None:
            cursor = 0
            for tid in task_ids:
                raw_marker = pipelined_results[cursor] if cursor < len(pipelined_results) else None
                cursor += 1
                marker_str = (
                    (raw_marker.decode("utf-8") if isinstance(raw_marker, bytes) else str(raw_marker))
                    if raw_marker is not None
                    else ""
                )
                is_cancelled = bool(marker_str and marker_str != "0")
                loc = locations.get(tid)
                if loc is not None:
                    claimed = pipelined_results[cursor] if cursor < len(pipelined_results) else None
                    cursor += 1
                    if claimed:
                        touched.add(tid)
                    else:
                        self._forget_entry(tid)
                        missed.add(tid)
                else:
                    self._forget_entry(tid)
                    missed.add(tid)
                if is_cancelled:
                    cancel_requested.add(tid)
        else:
            for tid in task_ids:
                raw_marker = await self._client.get(self._cancel_key(tid))
                marker_str = (
                    (raw_marker.decode("utf-8") if isinstance(raw_marker, bytes) else str(raw_marker))
                    if raw_marker is not None
                    else ""
                )
                is_cancelled = bool(marker_str and marker_str != "0")
                loc = locations.get(tid)
                if loc is not None and await self._xclaim_pel_entry(loc[0], consumer_group, loc[1]):
                    touched.add(tid)
                else:
                    self._forget_entry(tid)
                    missed.add(tid)
                if is_cancelled:
                    cancel_requested.add(tid)
        return QueueHeartbeatResult(
            touched_job_ids=frozenset(touched),
            missed_job_ids=frozenset(missed),
            cancel_requested_job_ids=frozenset(cancel_requested),
        )

    async def request_cancel(self, task_id: str) -> bool:
        """Flag an active task with a short-TTL cancel marker in RESP or forward to bound store."""
        if self._store_request_cancel is not None:
            res = self._store_request_cancel(task_id)
            return bool(await res if inspect.isawaitable(res) else res)
        if not task_id:
            return False
        locations = await self._locate_entries((task_id,), verify_cached=True)
        if task_id not in locations:
            return False
        ttl_seconds = max(60.0, self._visibility_timeout_seconds * 2.0)
        await self._client.set(self._cancel_key(task_id), "1", px=max(1, int(ttl_seconds * 1000)))
        return True

    async def nack_with_status(
        self,
        envelope: TaskEnvelope,
        *,
        error: Exception | str,
        delay_seconds: float | None = None,
        send_to_dlq: bool = False,
    ) -> tuple[bool, DeadLetterEntry | None]:
        """Nack task envelope and report whether the claim settlement succeeded."""
        consumer_group = self._consumer_group
        err_type = type(error).__name__ if isinstance(error, Exception) else "TaskExecutionError"
        err_msg = str(error)
        result: DeadLetterEntry | None = None
        dlq_key = f"{self._prefix}:dlq"
        scheduled_key = f"{self._prefix}:scheduled"
        retry_stream_key: str | None = None
        retry_entry_id: str | None = None
        retry_payload: str | None = None
        retry_lane: str | None = None
        due_at: float | None = None
        dest_key: str
        dest_maxlen = 0
        dest_fields: tuple[str, ...] = ()

        if send_to_dlq or envelope.attempt >= envelope.max_retries:
            dlq_id = uuid.uuid4().hex
            dlq_entry = DeadLetterEntry(
                dlq_id=dlq_id,
                envelope=envelope,
                error_type=err_type,
                error_message=err_msg,
                failed_at=time.time(),
            )
            dlq_payload = encode_json_bytes(dlq_entry).decode("utf-8")
            dest_key = dlq_key
            dest_maxlen = self._dlq_max_len
            dest_fields = ("payload", dlq_payload, "dlq_id", dlq_id)
            result = dlq_entry
        else:
            now = time.time()
            delay = delay_seconds if delay_seconds is not None else 1.0
            if delay <= 0.0:
                retry_env = msgspec.structs.replace(
                    envelope,
                    attempt=envelope.attempt + 1,
                    scheduled_at=None,
                    receipt_handle=None,
                )
                retry_lane = retry_env.lane
                retry_stream_key = f"{self._prefix}:lane:{retry_env.lane}"
                dest_key = retry_stream_key
                dest_fields = (
                    "payload",
                    encode_json_bytes(retry_env).decode("utf-8"),
                    "lane",
                    retry_env.lane,
                    "task_name",
                    retry_env.task_name,
                )
            else:
                due_at = now + delay
                retry_env = msgspec.structs.replace(
                    envelope,
                    attempt=envelope.attempt + 1,
                    scheduled_at=due_at,
                    receipt_handle=None,
                )
                retry_payload = encode_json_bytes(retry_env).decode("utf-8")
                dest_key = scheduled_key

        if envelope.receipt_handle:
            stream_key = f"{self._prefix}:lane:{envelope.lane}"
            cancel_key = self._cancel_key(envelope.task_id)
            if retry_payload is not None and due_at is not None:
                moved = await self._eval_lua(
                    _ACK_AND_ZADD_LUA,
                    3,
                    stream_key,
                    scheduled_key,
                    cancel_key,
                    consumer_group,
                    envelope.receipt_handle,
                    due_at,
                    retry_payload,
                )
                if int(moved or 0) <= 0:
                    return False, None
            else:
                raw_dest_id = await self._eval_lua(
                    _ACK_AND_XADD_LUA,
                    3,
                    stream_key,
                    dest_key,
                    cancel_key,
                    consumer_group,
                    envelope.receipt_handle,
                    dest_maxlen,
                    *dest_fields,
                )
                dest_id = _decode_str(raw_dest_id) if raw_dest_id else None
                if not dest_id:
                    return False, None
                if retry_stream_key is not None:
                    retry_entry_id = dest_id
        else:
            if retry_payload is not None and due_at is not None:
                await self._client.zadd(scheduled_key, {retry_payload: due_at})
            else:
                fields_map = {dest_fields[idx]: dest_fields[idx + 1] for idx in range(0, len(dest_fields), 2)}
                if dest_maxlen > 0:
                    await self._client.xadd(dest_key, fields_map, maxlen=dest_maxlen)
                else:
                    added_id = await self._client.xadd(dest_key, fields_map)
                    if retry_stream_key is not None:
                        retry_entry_id = added_id
            await self._clear_cancel_marker(envelope.task_id)
        self._forget_entry(envelope.task_id)

        if retry_stream_key is not None and retry_entry_id is not None and retry_lane is not None:
            self._remember_entry(envelope.task_id, retry_stream_key, retry_entry_id)
            await self._publish_wakeup(retry_lane)
        elif due_at is not None:
            self._record_scheduled_due(due_at)

        return True, result

    async def promote_scheduled(self, *, now: float | None = None, batch_size: int = 100) -> int:
        """Promote due items from ZSET into respective lane streams via atomic Lua."""
        current_time = now if now is not None else time.time()
        scheduled_key = f"{self._prefix}:scheduled"
        result = await self._eval_lua(
            PROMOTE_SCHEDULED_LUA,
            1,
            scheduled_key,
            current_time,
            self._prefix,
            batch_size,
        )
        if self._next_scheduled_due is not None and current_time >= self._next_scheduled_due:
            self._next_scheduled_due = None
        return int(result or 0)

    async def list_dlq(self, *, limit: int = 100) -> list[DeadLetterEntry]:
        """Fetch dead-letter entries from the DLQ stream."""
        if limit <= 0:
            return []
        dlq_key = f"{self._prefix}:dlq"
        results: list[DeadLetterEntry] = []
        for _, fields in await self._collect_stream_entries(dlq_key, limit=limit):
            norm_fields = _normalize_stream_fields(fields)
            payload = norm_fields.get("payload")
            if payload:
                entry = decode_json(payload, type=DeadLetterEntry)
                results.append(entry)
                if len(results) >= limit:
                    break
        return results

    async def replay_dlq(self, dlq_id: str) -> TaskEnvelope | None:
        """Locate entry in DLQ stream, re-enqueue into its lane stream, then delete it."""
        dlq_key = f"{self._prefix}:dlq"
        for entry_id, fields in await self._collect_stream_entries(dlq_key):
            norm_fields = _normalize_stream_fields(fields)
            if norm_fields.get("dlq_id") == dlq_id:
                payload = norm_fields.get("payload")
                if payload:
                    entry = decode_json(payload, type=DeadLetterEntry)
                    replayed_env = msgspec.structs.replace(
                        entry.envelope,
                        attempt=1,
                        scheduled_at=None,
                        receipt_handle=None,
                    )
                    enqueued = await self.enqueue(replayed_env)
                    await self._client.xdel(dlq_key, entry_id)
                    return enqueued
        return None

    async def acquire_lease(
        self,
        lease_key: str,
        owner_id: str,
        ttl_seconds: float,
        *,
        slot: str | None = None,
    ) -> CronLease | None:
        """Acquire lease key with owner_id and optional slot."""
        ttl_ms = max(1, int(ttl_seconds * 1000))
        full_key = f"{self._prefix}:lease:{lease_key}"
        payload = f"{owner_id}:{slot}" if slot else owner_id
        acquired = await self._client.set(full_key, payload, nx=True, px=ttl_ms)
        if acquired:
            return CronLease(
                lease_key=lease_key,
                owner_id=owner_id,
                expires_at=time.time() + ttl_seconds,
                last_slot=slot,
            )
        return await self.renew_lease(lease_key, owner_id, ttl_seconds, slot=slot)

    async def renew_lease(
        self,
        lease_key: str,
        owner_id: str,
        ttl_seconds: float,
        *,
        slot: str | None = None,
    ) -> CronLease | None:
        """Renew lease via atomic Lua script verifying ownership."""
        ttl_ms = max(1, int(ttl_seconds * 1000))
        full_key = f"{self._prefix}:lease:{lease_key}"
        result = await self._eval_lua(
            RENEW_LEASE_LUA,
            1,
            full_key,
            owner_id,
            ttl_ms,
            slot or "",
        )
        if result == 1:
            return CronLease(
                lease_key=lease_key,
                owner_id=owner_id,
                expires_at=time.time() + ttl_seconds,
                last_slot=slot,
            )
        return None

    async def get_task(self, task_id: str) -> TaskRecord | None:
        """Retrieve a ``TaskRecord`` snapshot for ``task_id`` across result keys, cache, DLQ, and lane streams."""
        result_rec = await self.aget_result(task_id)
        if result_rec is not None and result_rec.status in TERMINAL_STATUSES and result_rec.status != "dead_letter":
            return TaskRecord(
                task_id=result_rec.task_id,
                task_name="",
                status=result_rec.status,
                completed_at=result_rec.completed_at or None,
                result=result_rec.result,
                error=result_rec.error,
            )
        cached = self._entry_locations.get(task_id)
        if cached is not None:
            stream_key, entry_id = cached
            entries = await self._client.xrange(stream_key, min=entry_id, max=entry_id, count=1)
            if entries and entries[0][0] == entry_id:
                env = self._decode_envelope(entries[0][1], entry_id)
                if env.task_id == task_id:
                    return self._envelope_to_record(env)
            else:
                self._forget_entry(task_id)
        for entry in await self._list_all_dlq():
            if entry.envelope.task_id == task_id:
                return self._dlq_entry_to_record(entry)
        for lane in ("cpu", "io", "agent"):
            stream_key = f"{self._prefix}:lane:{lane}"
            for entry_id, fields in await self._collect_stream_entries(stream_key):
                env = self._decode_envelope(fields, entry_id)
                if env.task_id == task_id:
                    self._remember_entry(env.task_id, stream_key, entry_id)
                    return self._envelope_to_record(env)
        if result_rec is not None:
            return TaskRecord(
                task_id=result_rec.task_id,
                task_name="",
                status=result_rec.status,
                completed_at=result_rec.completed_at or None,
                result=result_rec.result,
                error=result_rec.error,
            )
        return None

    async def list_tasks(
        self,
        status: str | None = None,
        queue: str | None = None,
        lane: str | None = None,
        task_name: str | None = None,
        key: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[TaskRecord], int]:
        """List task records across lane and DLQ streams matching optional filters."""
        records: list[TaskRecord] = []
        target_lanes: tuple[str, ...] = (lane,) if lane is not None else ("cpu", "io", "agent")
        if status in (None, "ready", "pending"):
            for lane_name in target_lanes:
                stream_key = f"{self._prefix}:lane:{lane_name}"
                for entry_id, fields in await self._collect_stream_entries(stream_key):
                    records.append(self._envelope_to_record(self._decode_envelope(fields, entry_id)))
        if status in (None, "dead_letter"):
            records.extend(self._dlq_entry_to_record(dlq_entry) for dlq_entry in await self._list_all_dlq())
        filtered: list[TaskRecord] = []
        for rec in records:
            if status is not None and rec.status != status:
                continue
            if queue is not None and rec.queue != queue:
                continue
            if lane is not None and rec.lane != lane:
                continue
            if task_name is not None and rec.task_name != task_name:
                continue
            if key is not None and rec.idempotency_key != key:
                continue
            filtered.append(rec)
        filtered.sort(key=lambda item: item.enqueued_at, reverse=True)
        total = len(filtered)
        return filtered[offset : offset + max(0, limit)], total

    async def get_statistics(self, queue: str | None = None) -> dict[str, int]:
        """Return aggregated status, DLQ, and total counts from RESP streams."""
        records, total = await self.list_tasks(queue=queue, limit=100_000, offset=0)
        counts: dict[str, int] = {}
        for rec in records:
            counts[rec.status] = counts.get(rec.status, 0) + 1
        counts["dlq"] = counts.get("dead_letter", 0)
        counts["total"] = total
        return counts

    async def cancel_task(self, task_id: str, include_running: bool = False) -> bool:
        """Cancel a queued task in a lane stream and record cancelled result metadata."""
        consumer_group = self._consumer_group
        default_lane = self._default_lane
        for lane in dict.fromkeys(("cpu", "io", "agent", default_lane)):
            stream_key = f"{self._prefix}:lane:{lane}"
            for entry_id, fields in await self._collect_stream_entries(stream_key):
                env = self._decode_envelope(fields, entry_id)
                if env.task_id == task_id:
                    if include_running:
                        await self.request_cancel(task_id)
                        await self._client.xack(stream_key, consumer_group, entry_id)
                    await self._client.xdel(stream_key, entry_id)
                    self._forget_entry(task_id)
                    await self.astore_result(
                        TaskResultRecord(
                            task_id=task_id,
                            status="cancelled",
                            error="Cancelled",
                            completed_at=time.time(),
                        )
                    )
                    return True
        return False

    async def cancel_claimed(self, envelope: TaskEnvelope, *, error: str | None = None) -> bool:
        """Cancel an active claimed entry fenced on current consumer ownership."""
        if self._store_cancel_claimed is not None:
            res = self._store_cancel_claimed(
                envelope.task_id,
                attempt=envelope.attempt,
                worker_id=self._claim_id,
                error=error,
            )
            return bool(await res if inspect.isawaitable(res) else res)
        if not envelope.receipt_handle:
            return False
        consumer_group = self._consumer_group
        stream_key = f"{self._prefix}:lane:{envelope.lane}"
        cancelled = await self._eval_lua(
            _CANCEL_CLAIMED_STREAM_LUA,
            2,
            stream_key,
            self._cancel_key(envelope.task_id),
            consumer_group,
            self._claim_id,
            envelope.receipt_handle,
        )
        if int(cancelled or 0) <= 0:
            return False
        self._forget_entry(envelope.task_id)
        await self.astore_result(
            TaskResultRecord(
                task_id=envelope.task_id,
                status="cancelled",
                error=error or "Cancelled",
                completed_at=time.time(),
            )
        )
        return True

    async def retry_task(self, task_id: str) -> TaskEnvelope | None:
        """Replay a dead-lettered task matching ``task_id`` or ``dlq_id``."""
        direct = await self.replay_dlq(task_id)
        if direct is not None:
            return direct
        for entry in await self._list_all_dlq():
            if entry.envelope.task_id == task_id:
                return await self.replay_dlq(entry.dlq_id)
        return None

    async def purge_terminal(
        self,
        older_than_seconds: float | None = None,
        limit: int | None = None,
    ) -> int:
        """Delete dead-letter stream entries older than ``older_than_seconds`` up to ``limit``."""
        now = time.time()
        cutoff = (now - older_than_seconds) if older_than_seconds is not None else (now + 1.0)
        dlq_key = f"{self._prefix}:dlq"
        purged = 0
        for entry_id, fields in await self._collect_stream_entries(dlq_key):
            if limit is not None and purged >= limit:
                break
            norm_fields = _normalize_stream_fields(fields)
            payload = norm_fields.get("payload")
            if not payload:
                continue
            dlq_entry = decode_json(payload, type=DeadLetterEntry)
            if dlq_entry.failed_at <= cutoff:
                await self._client.xdel(dlq_key, entry_id)
                purged += 1
        return purged

    async def reserve_identity(
        self,
        key: str,
        task_id: str,
        *,
        ttl_seconds: float | None = None,
    ) -> bool:
        """Atomically reserve an identity key via SET NX."""
        ident_key = f"{self._prefix}:ident:{key}"
        px = max(1, int(ttl_seconds * 1000)) if ttl_seconds is not None else None
        acquired = await self._client.set(ident_key, task_id, nx=True, px=px)
        return bool(acquired)

    async def has_identity(self, key: str) -> bool:
        """Return True when an identity reservation exists."""
        ident_key = f"{self._prefix}:ident:{key}"
        return (await self._client.get(ident_key)) is not None

    async def reset_identity(self, key: str, *, expected_task_id: str | None = None) -> bool:
        """Delete an identity reservation key when supported by the underlying client."""
        ident_key = f"{self._prefix}:ident:{key}"
        if expected_task_id is not None:
            current = await self._client.get(ident_key)
            if current is None:
                return False
            current_str = current.decode("utf-8") if isinstance(current, bytes) else str(current)
            if current_str != expected_task_id:
                return False
        self._ensure_client_caps()
        if self._delete_fn is not None:
            deleted = await self._delete_fn(ident_key)
            return bool(deleted)
        result = await self._eval_lua(_DEL_KEY_LUA, 1, ident_key)
        return bool(result)

    async def on_drain(self) -> None:
        """Optional drain lifecycle hook invoked when a worker enters lame-duck shutdown."""
        return

    async def close(self) -> None:
        """Close client connections."""
        try:
            await self._client.aclose()
        finally:
            if self._sync_client is not None:
                self._sync_client.close()

    def _record_scheduled_due(self, due_at: float) -> None:
        """Track the earliest locally scheduled timestamp so due retries bypass promotion throttling."""
        if self._next_scheduled_due is None or due_at < self._next_scheduled_due:
            self._next_scheduled_due = due_at

    def _cache_client_caps(self, client: AsyncRESPStreamClient) -> None:
        self._caps_client = client
        self._has_evalsha = isinstance(client, _EvalShaCapable)
        self._has_script_load = isinstance(client, _ScriptLoadCapable)
        self._has_ack_cleanup = isinstance(client, _AckCleanupCapable)
        self._has_pipeline_commands = isinstance(client, _PipelineCommandsCapable)
        self._has_pipeline = isinstance(client, _PipelineCapable)
        self._has_xclaim = isinstance(client, _XClaimCapable)
        delete_fn: Any = getattr(client, "delete", None)
        self._delete_fn: Callable[..., Any] | None = delete_fn if callable(delete_fn) else None

    def _ensure_client_caps(self) -> AsyncRESPStreamClient:
        client = self._client
        if client is not self._caps_client:
            self._cache_client_caps(client)
        return client

    async def _retry_on_nogroup[T](
        self,
        stream_keys: Sequence[str],
        operation: "Callable[[], Awaitable[T]]",
    ) -> T:
        try:
            return await operation()
        except DatabaseError as exc:
            if not _is_nogroup_error(exc):
                raise
            for stream_key in stream_keys:
                self._created_groups.discard((stream_key, self._consumer_group))
                await self._ensure_group(stream_key, self._consumer_group)
            return await operation()

    def _maintenance_interval(self) -> float:
        vis = self._visibility_timeout_seconds
        if vis <= 0.25:
            return 0.0
        return min(1.0, vis / 4.0)

    async def _ensure_group(self, stream_key: str, consumer_group: str) -> None:
        pair = (stream_key, consumer_group)
        if pair in self._created_groups:
            return
        try:
            await self._client.xgroup_create(
                stream_key,
                consumer_group,
                id="0",
                mkstream=True,
            )
        except DatabaseError as exc:
            if not str(exc).startswith("BUSYGROUP"):
                raise
        self._created_groups.add(pair)

    async def _eval_lua(self, script: str, numkeys: int, *keys_and_args: Any) -> Any:
        client = self._ensure_client_caps()
        if self._has_evalsha:
            sha = self._script_shas.get(script)
            if sha is None:
                sha = hashlib.sha1(script.encode("utf-8"), usedforsecurity=False).hexdigest()
                self._script_shas[script] = sha
            try:
                return await cast("_EvalShaCapable", client).evalsha(sha, numkeys, *keys_and_args)
            except DatabaseError as exc:
                if "NOSCRIPT" not in str(exc):
                    raise
                if self._has_script_load:
                    loaded_sha = _decode_str(await cast("_ScriptLoadCapable", client).script_load(script))
                    if loaded_sha:
                        self._script_shas[script] = loaded_sha
                        return await cast("_EvalShaCapable", client).evalsha(loaded_sha, numkeys, *keys_and_args)
        return await client.eval(script, numkeys, *keys_and_args)

    async def _cleanup_acked_entry(self, stream_key: str, entry_id: str, task_id: str) -> None:
        cancel_key = self._cancel_key(task_id)
        client = self._ensure_client_caps()
        if self._has_ack_cleanup:
            await cast("_AckCleanupCapable", client).ack_cleanup(stream_key, entry_id, cancel_key)
            return
        if self._has_pipeline:
            pipe = cast("_PipelineCapable", client).pipeline()
            if isinstance(pipe, _StreamDeletePipeline):
                pipe.xdel(stream_key, entry_id)
                pipe.delete(cancel_key)
                await pipe.execute()
                return
            if isinstance(pipe, _CommandResultsPipeline):
                pipe.execute_command(["XDEL", stream_key, entry_id])
                pipe.execute_command(["DEL", cancel_key])
                await pipe.results()
                return
        await client.xdel(stream_key, entry_id)
        await self._clear_cancel_marker(task_id)

    @staticmethod
    def _envelope_to_record(env: TaskEnvelope) -> TaskRecord:
        return TaskRecord(
            task_id=env.task_id,
            task_name=env.task_name,
            status="ready",
            lane=env.lane,
            queue=env.queue,
            priority=env.priority,
            attempt=env.attempt,
            max_retries=env.max_retries,
            enqueued_at=env.enqueued_at,
            scheduled_at=env.scheduled_at,
            expires_at=env.expires_at,
            idempotency_key=env.idempotency_key,
            envelope=env,
            metadata=dict(env.metadata),
        )

    @staticmethod
    def _dlq_entry_to_record(entry: DeadLetterEntry) -> TaskRecord:
        env = entry.envelope
        return TaskRecord(
            task_id=env.task_id,
            task_name=env.task_name,
            status="dead_letter",
            lane=env.lane,
            queue=env.queue,
            priority=env.priority,
            attempt=env.attempt,
            max_retries=env.max_retries,
            enqueued_at=env.enqueued_at,
            scheduled_at=env.scheduled_at,
            expires_at=env.expires_at,
            completed_at=entry.failed_at,
            idempotency_key=env.idempotency_key,
            error=f"{entry.error_type}: {entry.error_message}",
            envelope=env,
            metadata=dict(env.metadata),
        )

    def _remember_entry(self, task_id: str, stream_key: str, entry_id: str) -> None:
        if task_id in self._entry_locations:
            self._entry_locations[task_id] = (stream_key, entry_id)
            return
        if len(self._entry_locations) >= _ENTRY_LOCATION_CACHE_LIMIT:
            oldest = next(iter(self._entry_locations))
            del self._entry_locations[oldest]
        self._entry_locations[task_id] = (stream_key, entry_id)

    def _forget_entry(self, task_id: str) -> None:
        self._entry_locations.pop(task_id, None)

    async def _xclaim_pel_entry(self, stream_key: str, consumer_group: str, entry_id: str) -> bool:
        client = self._ensure_client_caps()
        if self._has_xclaim:
            claimed = await cast("_XClaimCapable", client).xclaim(
                stream_key,
                consumer_group,
                self._claim_id,
                0,
                entry_id,
                justid=True,
            )
            return bool(claimed)
        claimed = await self._eval_lua(
            _XCLAIM_JUSTID_LUA,
            1,
            stream_key,
            consumer_group,
            self._claim_id,
            entry_id,
        )
        return bool(claimed)

    async def _locate_entries(
        self,
        task_ids: Sequence[str],
        *,
        verify_cached: bool = False,
    ) -> dict[str, tuple[str, str]]:
        found: dict[str, tuple[str, str]] = {}
        missing: set[str] = set()
        for tid in task_ids:
            cached = self._entry_locations.get(tid)
            if cached is None:
                missing.add(tid)
            elif verify_cached:
                entries = await self._client.xrange(cached[0], min=cached[1], max=cached[1], count=1)
                if entries and entries[0][0] == cached[1]:
                    found[tid] = cached
                else:
                    self._forget_entry(tid)
                    missing.add(tid)
            else:
                found[tid] = cached
        if not missing:
            return found

        default_lane = self._default_lane
        for lane in dict.fromkeys(("cpu", "io", "agent", default_lane)):
            if not missing:
                break
            stream_key = f"{self._prefix}:lane:{lane}"
            cursor = "-"
            prev_last_id: str | None = None
            while missing:
                batch = await self._client.xrange(stream_key, min=cursor, count=_XRANGE_SCAN_CHUNK)
                if not batch:
                    break
                last_id = batch[-1][0]
                for entry_id, fields in batch:
                    env = self._decode_envelope(fields, entry_id)
                    self._remember_entry(env.task_id, stream_key, entry_id)
                    if env.task_id in missing:
                        found[env.task_id] = (stream_key, entry_id)
                        missing.discard(env.task_id)
                if len(batch) < _XRANGE_SCAN_CHUNK or last_id == prev_last_id:
                    break
                prev_last_id = last_id
                cursor = f"({last_id}"
        return found

    def _cancel_key(self, task_id: str) -> str:
        return f"{self._prefix}:cancel:{task_id}"

    async def _collect_stream_entries(
        self,
        stream_key: str,
        *,
        limit: int | None = None,
    ) -> list[tuple[str, dict[str, Any]]]:
        collected: list[tuple[str, dict[str, Any]]] = []
        cursor = "-"
        prev_last_id: str | None = None
        while limit is None or len(collected) < limit:
            fetch = _XRANGE_SCAN_CHUNK if limit is None else min(_XRANGE_SCAN_CHUNK, limit - len(collected))
            batch = await self._client.xrange(stream_key, min=cursor, count=fetch)
            if not batch:
                break
            collected.extend(batch)
            last_id = batch[-1][0]
            if len(batch) < fetch or last_id == prev_last_id:
                break
            prev_last_id = last_id
            cursor = f"({last_id}"
        return collected

    async def _list_all_dlq(self) -> list[DeadLetterEntry]:
        dlq_key = f"{self._prefix}:dlq"
        results: list[DeadLetterEntry] = []
        for _, fields in await self._collect_stream_entries(dlq_key):
            norm_fields = _normalize_stream_fields(fields)
            payload = norm_fields.get("payload")
            if payload:
                results.append(decode_json(payload, type=DeadLetterEntry))
        return results

    async def _publish_wakeup(self, lane: str) -> None:
        if self._notification_source is None:
            return
        try:
            await self._notification_source.publish("vertebra_queue_wakeup", lane)
        except DatabaseError as exc:
            logger.warning(
                "Failed to publish queue wakeup notification for lane %s: %s",
                lane,
                exc,
            )

    async def _clear_cancel_marker(self, task_id: str) -> None:
        cancel_key = self._cancel_key(task_id)
        self._ensure_client_caps()
        if self._delete_fn is not None:
            await self._delete_fn(cancel_key)
            return
        result = await self._eval_lua(_DEL_KEY_LUA, 1, cancel_key)
        if result is None:
            await self._client.set(cancel_key, "", px=1)

    def _get_sync_client(self) -> SyncRESPStreamClient:
        if self._sync_client is not None:
            return self._sync_client
        sync_cli = getattr(self._client, "sync_client", None)
        if sync_cli is not None:
            return cast("SyncRESPStreamClient", sync_cli)
        self._sync_client = self._build_sync_client(self._config)
        return self._sync_client

    def _decode_envelope(self, fields: Any, receipt_handle: str) -> TaskEnvelope:
        norm_fields = _normalize_stream_fields(fields)
        payload_data = norm_fields.get("payload")
        if not payload_data:
            msg = "Missing payload in stream entry"
            raise ValueError(msg)
        env = decode_json(payload_data, type=TaskEnvelope)
        if receipt_handle:
            env = msgspec.structs.replace(env, receipt_handle=receipt_handle)
        return env

    @classmethod
    def _wrap_async_client(cls, client: Any) -> AsyncRESPStreamClient:
        raise NotImplementedError

    @classmethod
    def _wrap_sync_client(cls, client: Any) -> SyncRESPStreamClient:
        raise NotImplementedError

    @classmethod
    def _build_client(cls, config: QueueConfig | QueueBackendSettings) -> AsyncRESPStreamClient:
        cls._validate_resp_url(cls._DIALECT, config.backend_url)
        mod = ensure_module(
            cls._DIALECT.driver_module,
            package=cls._DIALECT.extra_package,
            extra=cls._DIALECT.extra_name,
        )
        client_cls = getattr(mod, cls._DIALECT.async_client_attr)
        return cls._wrap_async_client(client_cls(config.backend_url))

    @classmethod
    def _build_sync_client(cls, config: QueueConfig | QueueBackendSettings) -> SyncRESPStreamClient:
        cls._validate_resp_url(cls._DIALECT, config.backend_url)
        mod = ensure_module(
            cls._DIALECT.driver_module,
            package=cls._DIALECT.extra_package,
            extra=cls._DIALECT.extra_name,
        )
        client_cls = getattr(mod, cls._DIALECT.sync_client_attr)
        return cls._wrap_sync_client(client_cls(config.backend_url))

    @staticmethod
    def _validate_resp_url(dialect: RESPQueueDialect, url: str) -> None:
        """Validate backend URL schemes and host/socket constraints for a RESP queue dialect."""
        if url.startswith("memory://"):
            msg = f"{dialect.backend_name} does not support memory:// URLs"
            raise ImproperConfigurationError(msg)
        for scheme in dialect.rejected_schemes:
            if url.startswith(f"{scheme}://"):
                primary_rejected = dialect.rejected_schemes[0]
                msg = (
                    f"{primary_rejected}:// URLs are not supported by {dialect.backend_name}; "
                    f"use {dialect.alternative_backend} instead"
                )
                raise ImproperConfigurationError(msg)
        if not any(url.startswith(f"{scheme}://") for scheme in dialect.allowed_schemes):
            expected = (
                ", ".join(f"{s}://" for s in dialect.allowed_schemes[:-1]) + f", or {dialect.allowed_schemes[-1]}://"
            )
            msg = f"Unsupported {dialect.name.title()} URL scheme in {url!r}; expected {expected}"
            raise ImproperConfigurationError(msg)
        if url.startswith("unix://"):
            path = url.removeprefix("unix://")
            if not path or not path.strip("/"):
                msg = f"{dialect.name.title()} queue backend_url {url!r} has no socket path"
                raise ImproperConfigurationError(msg)
            return
        parsed = urllib.parse.urlparse(url)
        if not parsed.hostname:
            primary_scheme = dialect.allowed_schemes[0]
            msg = (
                f"{dialect.name.title()} queue backend_url {url!r} has no host; "
                f"pass a {primary_scheme}://host:port URL or client= to bind a stream client"
            )
            raise ImproperConfigurationError(msg)


PROMOTE_SCHEDULED_LUA = """
local scheduled_key = KEYS[1]
local now_ts = tonumber(ARGV[1])
local prefix = ARGV[2]
local limit = tonumber(ARGV[3])
local items = redis.call('ZRANGEBYSCORE', scheduled_key, '-inf', now_ts, 'LIMIT', 0, limit)
local promoted = 0
for _, raw in ipairs(items) do
    local ok, data = pcall(cjson.decode, raw)
    local lane = ok and type(data) == 'table' and (data.lane or data[3]) or nil
    if type(lane) ~= 'string' or lane == '' then
        lane = nil
    end
    local task_name = ok and type(data) == 'table' and (data.task_name or data[2] or '') or ''
    if ok and data and lane then
        local stream_key = prefix .. ':lane:' .. lane
        redis.call('XADD', stream_key, '*', 'payload', raw, 'lane', lane, 'task_name', task_name)
        redis.call('ZREM', scheduled_key, raw)
        promoted = promoted + 1
    else
        redis.call('XADD', prefix .. ':scheduled:quarantine', 'MAXLEN', '~', 10000, '*', 'payload', raw)
        redis.call('ZREM', scheduled_key, raw)
    end
end
return promoted
"""

RENEW_LEASE_LUA = """
local lease_key = KEYS[1]
local owner_id = ARGV[1]
local ttl_ms = tonumber(ARGV[2])
local new_slot = ARGV[3]
local current = redis.call('GET', lease_key)
if current then
    local sep = string.find(current, ':')
    local current_owner = current
    if sep then
        current_owner = string.sub(current, 1, sep - 1)
    end
    if current_owner == owner_id then
        local value = owner_id
        if new_slot and new_slot ~= '' then
            value = owner_id .. ':' .. new_slot
        else
            value = current
        end
        redis.call('SET', lease_key, value, 'PX', ttl_ms)
        return 1
    end
end
return 0
"""


_DEL_KEY_LUA = "return redis.call('DEL', KEYS[1])"
_XCLAIM_JUSTID_LUA = "return redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[2], 0, ARGV[3], 'JUSTID')"
_ACK_AND_XADD_LUA = """
local stream_key = KEYS[1]
local dest_key = KEYS[2]
local cancel_key = KEYS[3]
local group = ARGV[1]
local entry_id = ARGV[2]
local maxlen = tonumber(ARGV[3] or '0')
local acked = redis.call('XACK', stream_key, group, entry_id)
if tonumber(acked or 0) <= 0 then
    return false
end
local dest_id
if maxlen and maxlen > 0 then
    dest_id = redis.call('XADD', dest_key, 'MAXLEN', '~', maxlen, '*', unpack(ARGV, 4))
else
    dest_id = redis.call('XADD', dest_key, '*', unpack(ARGV, 4))
end
redis.call('XDEL', stream_key, entry_id)
redis.call('DEL', cancel_key)
return dest_id
"""
_ACK_AND_ZADD_LUA = """
local stream_key = KEYS[1]
local scheduled_key = KEYS[2]
local cancel_key = KEYS[3]
local group = ARGV[1]
local entry_id = ARGV[2]
local score = tonumber(ARGV[3])
local payload = ARGV[4]
local acked = redis.call('XACK', stream_key, group, entry_id)
if tonumber(acked or 0) <= 0 then
    return 0
end
redis.call('ZADD', scheduled_key, score, payload)
redis.call('XDEL', stream_key, entry_id)
redis.call('DEL', cancel_key)
return 1
"""
_CANCEL_CLAIMED_STREAM_LUA = """
local stream_key = KEYS[1]
local cancel_key = KEYS[2]
local group = ARGV[1]
local consumer = ARGV[2]
local entry_id = ARGV[3]
local pending = redis.call('XPENDING', stream_key, group, entry_id, entry_id, 1)
if not pending or #pending == 0 then
    return 0
end
local owner = pending[1][2]
if owner ~= consumer then
    return 0
end
local acked = redis.call('XACK', stream_key, group, entry_id)
if tonumber(acked or 0) <= 0 then
    return 0
end
redis.call('XDEL', stream_key, entry_id)
redis.call('DEL', cancel_key)
return 1
"""


def _is_nogroup_error(exc: DatabaseError) -> bool:
    return "NOGROUP" in str(exc)


def _normalize_stream_fields(fields: Any) -> dict[str, Any]:
    """Convert stream entry fields into a normalized string-keyed dictionary."""
    if isinstance(fields, dict):
        return {k.decode("utf-8") if isinstance(k, bytes) else str(k): v for k, v in fields.items()}
    if isinstance(fields, (list, tuple)):
        if fields and isinstance(fields[0], (list, tuple)) and len(fields[0]) == 2:
            return {(k.decode("utf-8") if isinstance(k, bytes) else str(k)): v for k, v in fields}
        res: dict[str, Any] = {}
        for i in range(0, len(fields) - 1, 2):
            k = fields[i].decode("utf-8") if isinstance(fields[i], bytes) else str(fields[i])
            res[k] = fields[i + 1]
        return res
    return {}


def _decode_str(val: Any) -> str:
    return val.decode("utf-8") if isinstance(val, bytes) else str(val)


def _decode_stream_entries(raw: Any) -> list[tuple[str, dict[str, Any]]]:
    if not raw:
        return []
    return [
        (_decode_str(item[0]), _normalize_stream_fields(item[1]))
        for item in raw
        if isinstance(item, (list, tuple)) and len(item) >= 2
    ]


class BaseAsyncRESPStreamAdapter:
    """Shared async adapter bridging a native Redis/Valkey client to `AsyncRESPStreamClient`."""

    __slots__ = ("_client",)

    _AS_PAIRS: ClassVar[bool] = False
    _XRANGE_START_END: ClassVar[bool] = False
    _EVAL_ATTR: ClassVar[str] = "eval"
    _ASYNC_CLOSE: ClassVar[bool] = True

    def __init__(self, client: Any) -> None:
        self._client = client

    async def xgroup_create(self, stream: str, group: str, id: str = "$", mkstream: bool = False) -> Any:
        """Create consumer group on stream."""
        return await self._client.xgroup_create(stream, group, id=id, mkstream=mkstream)

    async def xadd(
        self,
        stream: str,
        fields: "Mapping[str, Any]",
        id: str = "*",
        maxlen: int | None = None,
        approximate: bool = True,
    ) -> str:
        """Append entry to stream."""
        payload: Any = (
            [(k, v if isinstance(v, (str, bytes)) else str(v)) for k, v in fields.items()]
            if self._AS_PAIRS
            else dict(fields)
        )
        return _decode_str(await self._client.xadd(stream, payload, id=id, maxlen=maxlen, approximate=approximate))

    async def xreadgroup(
        self,
        group: str,
        consumer: str,
        streams: "Mapping[str, str]",
        count: int | None = None,
        block: int | None = None,
    ) -> list[Any]:
        """Read entries from streams via consumer group."""
        stream_arg: Any = list(streams.items()) if self._AS_PAIRS else dict(streams)
        res = await self._client.xreadgroup(group, consumer, stream_arg, count=count, block_ms=block)
        return list(res) if res is not None else []

    async def xack(self, stream: str, group: str, *ids: str) -> int:
        """Acknowledge processed stream entries."""
        return int(await self._client.xack(stream, group, list(ids)))

    async def xautoclaim(
        self,
        stream: str,
        group: str,
        consumer: str,
        min_idle_time: int,
        start_id: str = "0-0",
        count: int | None = None,
    ) -> tuple[str, list[tuple[str, dict[str, Any]]], list[str]]:
        """Reclaim pending entries exceeding idle time."""
        res = await self._client.xautoclaim(stream, group, consumer, min_idle_time, start_id=start_id, count=count)
        if not res or len(res) < 3:
            return "0-0", [], []
        next_id, raw_entries, deleted = res
        return _decode_str(next_id), _decode_stream_entries(raw_entries), [_decode_str(d) for d in deleted]

    async def xrange(
        self,
        stream: str,
        min: str = "-",
        max: str = "+",
        count: int | None = None,
    ) -> list[tuple[str, dict[str, Any]]]:
        """Read range of stream entries."""
        raw = (
            await self._client.xrange(stream, start=min, end=max, count=count)
            if self._XRANGE_START_END
            else await self._client.xrange(stream, min=min, max=max, count=count)
        )
        return _decode_stream_entries(raw)

    async def xdel(self, stream: str, *ids: str) -> int:
        """Delete stream entries by ID."""
        return int(await self._client.xdel(stream, list(ids)))

    async def zadd(self, key: str, mapping: "Mapping[str, float]") -> int:
        """Add members to sorted set."""
        payload: Any = list(mapping.items()) if self._AS_PAIRS else dict(mapping)
        return int(await self._client.zadd(key, payload))

    async def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> Any:
        """Evaluate Lua script."""
        keys = list(keys_and_args[:numkeys])
        args = list(keys_and_args[numkeys:])
        if self._EVAL_ATTR == "eval_script":
            return await self._client.eval_script(script, keys, args)
        return await self._client.eval(script, keys, args)

    async def evalsha(self, sha: str, numkeys: int, *keys_and_args: Any) -> Any:
        """Evaluate cached Lua script by SHA1 digest."""
        if self._EVAL_ATTR == "eval_script":
            return await self._client.execute_command(["EVALSHA", sha, str(numkeys), *(str(a) for a in keys_and_args)])
        return await self._client.evalsha(sha, list(keys_and_args[:numkeys]), list(keys_and_args[numkeys:]))

    async def delete(self, *keys: str) -> int:
        """Delete one or more keys."""
        if self._AS_PAIRS:
            return int(await self._client.delete(*keys))
        return int(await self._client.delete(list(keys)))

    async def ack_cleanup(self, stream: str, entry_id: str, cancel_key: str) -> None:
        """Pipeline stream entry deletion and cancel-marker removal in a single round trip."""
        pipe = self._client.pipeline()
        if self._AS_PAIRS:
            pipe.xdel(stream, entry_id)
            pipe.delete(cancel_key)
            await pipe.execute()
            return
        pipe.execute_command(["XDEL", stream, entry_id])
        pipe.execute_command(["DEL", cancel_key])
        await pipe.results()

    async def pipeline_commands(self, commands: Sequence[list[str]]) -> list[Any] | None:
        """Execute ``commands`` in a single pipelined round trip and return raw replies."""
        if not commands:
            return []
        pipe = self._client.pipeline()
        if self._AS_PAIRS:
            for command in commands:
                pipe.execute_command(*command)
            raw = await pipe.execute()
        else:
            for command in commands:
                pipe.execute_command(command)
            raw = await pipe.results()
        return list(raw) if isinstance(raw, list | tuple) else None

    async def xclaim(
        self,
        stream: str,
        group: str,
        consumer: str,
        min_idle_time: int,
        *ids: str,
        justid: bool = False,
    ) -> list[Any]:
        """Claim pending stream entries or reset their PEL idle time."""
        if not ids:
            return []
        args: list[Any] = [group, consumer, str(min_idle_time), *ids]
        if justid:
            args.append("JUSTID")
            placeholders = ", ".join(f"ARGV[{i}]" for i in range(1, len(args) + 1))
            res = await self.eval(
                f"return redis.call('XCLAIM', KEYS[1], {placeholders})",
                1,
                stream,
                *args,
            )
            return [_decode_str(item) for item in (res or ())]
        placeholders = ", ".join(f"ARGV[{i}]" for i in range(1, len(args) + 1))
        res = await self.eval(
            f"return redis.call('XCLAIM', KEYS[1], {placeholders})",
            1,
            stream,
            *args,
        )
        return _decode_stream_entries(res)

    async def set(self, key: str, value: str, nx: bool = False, px: int | None = None) -> Any:
        """Set key with optional NX and PX options."""
        return await self._client.set(key, value, nx=nx, px=px)

    async def get(self, key: str) -> str | None:
        """Get string value by key."""
        raw = await self._client.get(key)
        return None if raw is None else _decode_str(raw)

    async def aclose(self) -> None:
        """Close client connection."""
        if self._ASYNC_CLOSE:
            await self._client.aclose()
        else:
            self._client.close()


class BaseSyncRESPStreamAdapter:
    """Shared sync adapter bridging a native Redis/Valkey client to `SyncRESPStreamClient`."""

    __slots__ = ("_client",)

    _AS_PAIRS: ClassVar[bool] = False

    def __init__(self, client: Any) -> None:
        self._client = client

    def xadd(
        self,
        stream: str,
        fields: "Mapping[str, Any]",
        id: str = "*",
        maxlen: int | None = None,
        approximate: bool = True,
    ) -> str:
        """Append entry to stream."""
        payload: Any = (
            [(_decode_str(k), v if isinstance(v, (str, bytes)) else str(v)) for k, v in fields.items()]
            if self._AS_PAIRS
            else dict(fields)
        )
        return _decode_str(self._client.xadd(stream, payload, id=id, maxlen=maxlen, approximate=approximate))

    def zadd(self, key: str, mapping: "Mapping[str, float]") -> int:
        """Add members to sorted set."""
        payload: Any = [(_decode_str(k), float(v)) for k, v in mapping.items()] if self._AS_PAIRS else dict(mapping)
        return int(self._client.zadd(key, payload))

    def set(self, key: str, value: str, nx: bool = False, px: int | None = None) -> Any:
        """Set key with optional NX and PX options."""
        return self._client.set(key, value, nx=nx, px=px)

    def get(self, key: str) -> str | None:
        """Get string value by key."""
        raw = self._client.get(key)
        return None if raw is None else _decode_str(raw)

    def publish(self, channel: str, message: Any) -> int:
        """Publish message to channel."""
        return int(self._client.publish(channel, message))

    def close(self) -> None:
        """Close client connection."""
        self._client.close()


@runtime_checkable
class _XClaimCapable(Protocol):
    """Optional stream client capability exposing Redis/Valkey ``XCLAIM``."""

    async def xclaim(
        self,
        stream: str,
        group: str,
        consumer: str,
        min_idle_time: int,
        *ids: str,
        justid: bool = False,
    ) -> list[Any]:
        """Claim or reset idle time of pending stream entries."""
        ...
