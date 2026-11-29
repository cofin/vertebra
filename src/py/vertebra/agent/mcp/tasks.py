"""Durable async tasks management for Model Context Protocol (MCP) 2026-07-28.

This module provides TaskRecord and MCPTaskStore implementing io.modelcontextprotocol/tasks
with owner isolation, TTL expiry, and background queue lane integration.
"""

import asyncio
import contextlib
import inspect
import secrets
import time
from collections.abc import Callable, Mapping
from copy import deepcopy
from datetime import UTC, datetime
from threading import RLock
from typing import Any, Literal, cast, overload

import anyio
import msgspec

from vertebra.agent.core.cursor import paginate_sequence
from vertebra.agent.core.sse import SseFrame, SseStreamBroker
from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.cache import SyncCacheStore
from vertebra.framework.queues.base import TaskDef, TaskLane
from vertebra.utils.serializers import decode_json, encode_json_bytes

MCPTaskStatus = Literal["working", "input_required", "completed", "failed", "cancelled"]
_UNSCOPED_OWNER: Any = object()


class TaskLookupError(Exception):
    """Raised when a task does not exist or caller ownership fails validation."""


class TaskStateError(Exception):
    """Raised when a task operation is invalid for the current task state."""


class TaskRecord(msgspec.Struct, frozen=True, kw_only=True):
    """Immutable snapshot of an MCP io.modelcontextprotocol/tasks execution record."""

    task_id: str
    """Unique task identifier (`task_<hex>`)."""
    owner_id: str | None
    """Caller ownership key isolating task visibility across tenants."""
    tool_name: str
    """Name of the MCP tool executing asynchronously."""
    status: MCPTaskStatus
    """Current lifecycle state (`working`, `input_required`, `completed`, `failed`, `cancelled`)."""
    created_at_iso: str
    """ISO-8601 UTC timestamp when the task was created."""
    last_updated_at_iso: str
    """ISO-8601 UTC timestamp of the most recent status transition."""
    ttl_ms: int
    """Time-to-live retention window in milliseconds."""
    poll_interval_ms: int = 1000
    """Recommended client polling interval in milliseconds."""
    status_message: str | None = None
    """Human-readable progress or error summary."""
    input_requests: dict[str, dict[str, Any]] | None = None
    """Pending input prompts required from the caller when `status` is `"input_required"`."""
    inputs_received: dict[str, Any] | None = None
    """Caller-supplied input values submitted to resume the task."""
    result: dict[str, Any] | None = None
    """Final tool output payload when `status` is `"completed"`."""
    error: dict[str, Any] | None = None
    """Structured error details when `status` is `"failed"`."""
    notification_session: str | None = None
    """Actual session that created the task and may receive its status."""

    @property
    def is_terminal(self) -> bool:
        """Return True if the task has reached a final state."""
        return self.status in ("completed", "failed", "cancelled")


class MCPTaskConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Configuration options for MCP tasks execution."""

    enabled: bool = True
    """Enable durable `tasks/get`, `tasks/list`, `tasks/update`, and `tasks/cancel` methods."""
    default_ttl_ms: int = 300_000
    """Default retention TTL in milliseconds (`5 minutes`) for newly created tasks."""
    max_ttl_ms: int = 3_600_000
    """Maximum allowed task TTL in milliseconds (`1 hour`)."""
    poll_interval_ms: int = 1_000
    """Default polling interval hint in milliseconds returned to MCP clients."""

    def __post_init__(self) -> None:
        if min(self.default_ttl_ms, self.max_ttl_ms, self.poll_interval_ms) <= 0:
            raise ValueError("MCP task retention and poll intervals must be positive and bounded")


class MCPTaskStore:
    """Owner-scoped store managing async task records and notifications."""

    def __init__(
        self,
        config: MCPTaskConfig | None = None,
        queue_service: Any | None = None,
        telemetry: AgentTelemetryRecorder | None = None,
        stream_broker: SseStreamBroker | None = None,
        _clock: Callable[[], float] | None = None,
    ) -> None:
        self.config = config if config is not None else MCPTaskConfig()
        self.queue_service = queue_service
        self.telemetry = telemetry if telemetry is not None else AgentTelemetryRecorder()
        self.stream_broker = stream_broker
        self._clock: Callable[[], float] = _clock if _clock is not None else time.time
        self._lock = RLock()
        self._tasks: dict[str, TaskRecord] = {}
        self._created_at_ms: dict[str, int] = {}
        self._waiters: dict[str, set[Callable[[], None]]] = {}

    @property
    def atomic_transitions(self) -> bool:
        """Whether this store can commit state changes atomically on its backing storage."""
        return True

    def prune_expired(self) -> int:
        """Remove task records whose creation timestamp plus ttl_ms has elapsed."""
        with self._lock:
            return self._prune_expired()

    def _prune_expired(self) -> int:
        now_ms = int(self._clock() * 1000)
        expired_ids: list[str] = []
        for task_id, task in self._tasks.items():
            created_ms = self._created_at_ms.get(task_id)
            if created_ms is None:
                created_ms = int(datetime.fromisoformat(task.created_at_iso).timestamp() * 1000)
            if now_ms >= created_ms + task.ttl_ms:
                expired_ids.append(task_id)
        for task_id in expired_ids:
            self._remove_task(task_id)
        return len(expired_ids)

    async def enqueue_execution(
        self,
        task_id: str,
        runner: Callable[..., Any],
        *,
        task_name: str = "vertebra.mcp.execute_task",
        lane: str = "agent",
        **kwargs: Any,
    ) -> Any:
        """Schedule async task execution through the configured QueueService."""
        if self.queue_service is None:
            return None
        if (
            callable(getattr(self.queue_service, "register", None))
            and isinstance(getattr(self.queue_service, "registered_tasks", None), dict)
            and task_name not in self.queue_service.registered_tasks
        ):
            self.queue_service.register(TaskDef(name=task_name, fn=runner, lane=cast("TaskLane", lane)))
        outcome = self.queue_service.enqueue(
            task_name,
            task_id=task_id,
            lane=lane,
            idempotency_key=task_id,
            **kwargs,
        )
        if inspect.isawaitable(outcome):
            return await outcome
        return outcome

    def create(
        self,
        tool_name: str,
        owner_id: str | None,
        ttl_ms: int | None = None,
        poll_interval_ms: int | None = None,
        *,
        notification_session: str | None = None,
    ) -> TaskRecord:
        """Create and persist a new task record in working state."""
        requested_ttl = self.config.default_ttl_ms if ttl_ms is None else ttl_ms
        poll_interval = self.config.poll_interval_ms if poll_interval_ms is None else poll_interval_ms
        if requested_ttl <= 0 or poll_interval <= 0:
            raise ValueError("MCP task retention and poll intervals must be positive")
        with self._lock:
            self._prune_expired()
            task_id = f"task_{secrets.token_hex(16)}"
            now_ms = int(self._clock() * 1000)
            now = self._now_iso()
            task = TaskRecord(
                task_id=task_id,
                owner_id=owner_id,
                tool_name=tool_name,
                status="working",
                created_at_iso=now,
                last_updated_at_iso=now,
                ttl_ms=min(requested_ttl, self.config.max_ttl_ms),
                poll_interval_ms=poll_interval,
                notification_session=notification_session,
            )
            self._store_task(task, created_at_ms=now_ms)
            self._emit_status(task)
            return task

    @overload
    def get(self, task_id: str) -> TaskRecord: ...

    @overload
    def get(self, task_id: str, owner_id: str | None) -> TaskRecord: ...

    def get(self, task_id: str, owner_id: str | None = _UNSCOPED_OWNER) -> TaskRecord:
        """Retrieve a task record enforcing owner isolation."""
        with self._lock:
            task = self._fetch_task(task_id)
            if task is not None and self._expired(task):
                self._remove_task(task_id)
                task = None
            if task is None or (owner_id is not _UNSCOPED_OWNER and task.owner_id != owner_id):
                raise TaskLookupError(f"Task '{task_id}' not found")
            return task

    def _expired(self, task: TaskRecord) -> bool:
        created = self._created_at_ms.get(task.task_id)
        if created is None:
            created = int(datetime.fromisoformat(task.created_at_iso).timestamp() * 1000)
        return int(self._clock() * 1000) >= created + task.ttl_ms

    def list_for_owner(
        self,
        owner_id: str | None,
        cursor: str | None = None,
        limit: int = 50,
    ) -> tuple[list[TaskRecord], str | None]:
        """List tasks matching owner_id using cursor pagination."""
        with self._lock:
            self._prune_expired()
            matched = [task for task in self._iter_tasks(owner_id=owner_id) if task.owner_id == owner_id]
        matched.sort(key=lambda task: task.created_at_iso, reverse=True)
        page = paginate_sequence(matched, cursor=cursor, page_size=limit)
        return list(page.items), page.next_cursor

    async def wait_for_result(
        self,
        task_id: str,
        owner_id: str | None = None,
        timeout_s: float = 30.0,
    ) -> TaskRecord:
        """Wait until a task reaches a terminal state or requires input."""
        with anyio.fail_after(timeout_s):
            while True:
                task = self.get(task_id, owner_id)
                if task.is_terminal or task.status == "input_required":
                    return task
                await self._wait_for_change(task)

    async def wait_for_input(self, task_id: str, owner_id: str | None, *, timeout_s: float = 30.0) -> dict[str, Any]:
        """Wait for the outstanding input round to clear, or fail if the task ends."""
        with anyio.fail_after(timeout_s):
            while True:
                task = self.get(task_id, owner_id)
                if task.is_terminal:
                    raise TaskStateError(f"Task {task_id} ended before input was available")
                if task.status == "working" and task.inputs_received:
                    return deepcopy(task.inputs_received)
                await self._wait_for_change(task)

    async def _wait_for_change(self, previous: TaskRecord) -> None:
        event = anyio.Event()
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            wake = event.set
        else:

            def wake() -> None:
                with contextlib.suppress(RuntimeError):
                    loop.call_soon_threadsafe(event.set)

        task_id = previous.task_id
        with self._lock:
            if self._fetch_task(task_id) is not previous:
                return
            callbacks = self._waiters.setdefault(task_id, set())
            callbacks.add(wake)
        try:
            remaining = max(
                0.001,
                previous.ttl_ms / 1000 - (self._clock() - datetime.fromisoformat(previous.created_at_iso).timestamp()),
            )
            with anyio.move_on_after(remaining):
                await event.wait()
        finally:
            with self._lock:
                callbacks.discard(wake)
                if not callbacks and self._waiters.get(task_id) is callbacks:
                    self._waiters.pop(task_id, None)

    def _wake_waiters(self, task_id: str) -> None:
        for wake in self._waiters.pop(task_id, ()):
            wake()

    def require_input(
        self,
        task_id: str,
        input_requests: dict[str, dict[str, Any]],
        status_message: str | None = None,
    ) -> TaskRecord:
        """Publish a new input round with task-lifetime-unique request keys."""
        if not input_requests or any(not isinstance(key, str) or not key for key in input_requests):
            raise TaskStateError("MCP task input requests require nonempty keys")
        with self._lock:
            current = self.get(task_id)
            if current.status != "working":
                raise TaskStateError(f"Cannot require input while task {task_id} is '{current.status}'")
            if (current.inputs_received or {}).keys() & input_requests.keys():
                raise TaskStateError("MCP task input request keys cannot be reused")
            return self._transition(
                current,
                status="input_required",
                status_message=status_message or "Additional input required",
                input_requests=deepcopy(input_requests),
            )

    def submit_input(
        self,
        task_id: str,
        owner_id: str | None,
        inputs: dict[str, Any],
    ) -> TaskRecord:
        """Resume a session-revision waiting task with its application-defined input values."""
        with self._lock:
            current = self.get(task_id, owner_id)
            if current.status != "input_required":
                raise TaskStateError(f"Task {task_id} is in status '{current.status}', expected 'input_required'")
            return self._transition(
                current,
                status="working",
                status_message="Input received; resuming execution",
                input_requests=None,
                inputs_received={**(current.inputs_received or {}), **deepcopy(inputs)},
            )

    def submit_input_responses(
        self,
        task_id: str,
        owner_id: str | None,
        responses: Mapping[str, Any],
        validate: Callable[[dict[str, Any], Any], dict[str, Any]],
    ) -> TaskRecord:
        """Apply responses to currently outstanding keys as one owner-scoped transition."""
        with self._lock:
            current = self.get(task_id, owner_id)
            if current.status != "input_required":
                return current
            remaining = dict(current.input_requests or {})
            matching = responses.keys() & remaining.keys()
            if not matching:
                return current
            accepted = {key: validate(remaining.pop(key), responses[key]) for key in matching}
            return self._transition(
                current,
                status="input_required" if remaining else "working",
                status_message="Additional input required" if remaining else "Input received; resuming execution",
                input_requests=remaining or None,
                inputs_received={**(current.inputs_received or {}), **deepcopy(accepted)},
            )

    def cancel(
        self,
        task_id: str,
        owner_id: str | None = None,
        reason: str | None = None,
    ) -> TaskRecord:
        """Cancel an owned task unless work already reached a terminal state."""
        return self.cancel_if_active(task_id, owner_id, reason)[0]

    def cancel_if_active(
        self,
        task_id: str,
        owner_id: str | None = None,
        reason: str | None = None,
    ) -> tuple[TaskRecord, bool]:
        """Return the final task and whether this request won the cancellation."""
        with self._lock:
            current = self.get(task_id, owner_id)
            if current.is_terminal:
                return current, False
            updated = self._transition(
                current,
                status="cancelled",
                status_message=reason or "Task cancelled by client",
                input_requests=None,
                result=None,
                error=None,
            )
            return updated, True

    def complete(self, task_id: str, result: dict[str, Any]) -> TaskRecord:
        """Commit a completed tool result under the task's state lock."""
        with self._lock:
            current = self.get(task_id)
            if current.is_terminal:
                return current
            return self._transition(
                current,
                status="completed",
                status_message="Completed successfully",
                input_requests=None,
                result=deepcopy(result),
                error=None,
            )

    def fail(self, task_id: str, error: dict[str, Any]) -> TaskRecord:
        """Commit a JSON-RPC failure under the task's state lock."""
        with self._lock:
            current = self.get(task_id)
            if current.is_terminal:
                return current
            return self._transition(
                current,
                status="failed",
                status_message=str(error.get("message") or "Task execution failed"),
                input_requests=None,
                result=None,
                error=deepcopy(error),
            )

    def _transition(self, current: TaskRecord, **changes: Any) -> TaskRecord:
        updated = msgspec.structs.replace(current, last_updated_at_iso=self._now_iso(), **changes)
        self._store_task(updated)
        self._wake_waiters(current.task_id)
        self._emit_status(updated)
        return updated

    def _store_task(self, task: TaskRecord, *, created_at_ms: int | None = None) -> None:
        self._tasks[task.task_id] = task
        if created_at_ms is not None:
            self._created_at_ms[task.task_id] = created_at_ms

    def _fetch_task(self, task_id: str) -> TaskRecord | None:
        return self._tasks.get(task_id)

    def _iter_tasks(self, *, owner_id: str | None = None) -> list[TaskRecord]:
        _ = owner_id
        return list(self._tasks.values())

    def _remove_task(self, task_id: str) -> None:
        self._tasks.pop(task_id, None)
        self._created_at_ms.pop(task_id, None)
        self._wake_waiters(task_id)

    def _now_iso(self) -> str:
        return datetime.fromtimestamp(self._clock(), tz=UTC).isoformat()

    def _emit_status(self, task: TaskRecord) -> None:
        if self.stream_broker is not None and task.notification_session is not None:
            payload = encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "method": "notifications/tasks/status",
                    "params": {
                        "taskId": task.task_id,
                        "status": task.status,
                        "statusMessage": task.status_message,
                        "isTerminal": task.is_terminal,
                    },
                }
            )
            frame = SseFrame(
                event="notifications/tasks/status",
                data=payload.decode("utf-8"),
            )
            self.stream_broker.publish(task.notification_session, frame)


class CacheMCPTaskStore(MCPTaskStore):
    """Distributed owner-scoped MCP task store backed by SyncCacheStore."""

    def __init__(
        self,
        store: SyncCacheStore | None = None,
        *,
        cache_url: str = "memory://",
        key_prefix: str = "vtb:mcp:task:",
        config: MCPTaskConfig | None = None,
        queue_service: Any | None = None,
        telemetry: AgentTelemetryRecorder | None = None,
        stream_broker: SseStreamBroker | None = None,
        _clock: Callable[[], float] | None = None,
    ) -> None:
        super().__init__(
            config=config,
            queue_service=queue_service,
            telemetry=telemetry,
            stream_broker=stream_broker,
            _clock=_clock,
        )
        self.key_prefix = key_prefix
        self._owns_store = store is None
        self._store: SyncCacheStore = (
            store if store is not None else SyncCacheStore(cache_url, key_prefix=key_prefix, _clock=_clock)
        )
        memory = self._store._state
        self._atomic_transitions = memory is not None and self._store._l1 is None
        if memory is not None and self._atomic_transitions:
            self._lock = memory.lock

    @property
    def atomic_transitions(self) -> bool:
        """Whether handles share the backing memory store's lock."""
        return self._atomic_transitions

    def _prune_expired(self) -> int:
        """Remove cached task records whose creation timestamp plus ttl_ms has elapsed."""
        now_ms = int(self._clock() * 1000)
        task_ids = self._load_id_list(self._all_key())
        if not task_ids:
            return 0
        kept_ids: list[str] = []
        pruned = 0
        for task_id in task_ids:
            entry = self._load_entry(task_id)
            if entry is None:
                pruned += 1
                continue
            task, created_ms = entry
            if now_ms >= created_ms + task.ttl_ms:
                self._store.delete(self._item_key(task_id))
                pruned += 1
            else:
                kept_ids.append(task_id)
        if pruned:
            self._save_id_list(self._all_key(), kept_ids)
        return pruned

    async def _wait_for_change(self, previous: TaskRecord) -> None:
        await anyio.sleep(min(previous.poll_interval_ms / 1000, 0.02))

    def close(self) -> None:
        """Release the backing SyncCacheStore if owned by this task store."""
        if self._owns_store:
            self._store.close()

    def _item_key(self, task_id: str) -> str:
        return f"{self.key_prefix}item:{task_id}"

    def _owner_key(self, owner_id: str | None) -> str:
        encoded = owner_id if owner_id is not None else "__anonymous__"
        return f"{self.key_prefix}owner:{encoded}"

    def _all_key(self) -> str:
        return f"{self.key_prefix}all"

    def _load_entry(self, task_id: str) -> tuple[TaskRecord, int] | None:
        raw = self._store.get(self._item_key(task_id))
        if raw is None:
            return None
        parsed = decode_json(raw)
        if not isinstance(parsed, dict) or "task" not in parsed:
            return None
        task = msgspec.convert(parsed["task"], TaskRecord)
        created_ms = int(
            parsed.get(
                "created_at_ms",
                int(datetime.fromisoformat(task.created_at_iso).timestamp() * 1000),
            )
        )
        return task, created_ms

    def _load_id_list(self, key: str) -> list[str]:
        raw = self._store.get(key)
        if raw is None:
            return []
        parsed = decode_json(raw)
        if not isinstance(parsed, list):
            return []
        return [str(item) for item in parsed]

    def _save_id_list(self, key: str, ids: list[str]) -> None:
        if not ids:
            self._store.delete(key)
            return
        unique_ids = list(dict.fromkeys(ids))
        self._store.set(key, encode_json_bytes(unique_ids), ttl=max(self.config.max_ttl_ms / 1000.0, 3600.0))

    def _store_task(self, task: TaskRecord, *, created_at_ms: int | None = None) -> None:
        existing = self._load_entry(task.task_id)
        effective_created_ms = created_at_ms
        if existing is not None:
            existing_task, existing_created_ms = existing
            if existing_task.is_terminal:
                return
            if effective_created_ms is None:
                effective_created_ms = existing_created_ms
        if effective_created_ms is None:
            effective_created_ms = int(self._clock() * 1000)

        elapsed_ms = max(0, int(self._clock() * 1000) - effective_created_ms)
        remaining_ttl_s = max(0.001, (task.ttl_ms - elapsed_ms) / 1000.0)
        payload = {"task": msgspec.to_builtins(task), "created_at_ms": effective_created_ms}
        self._store.set(self._item_key(task.task_id), encode_json_bytes(payload), ttl=remaining_ttl_s)

        all_ids = self._load_id_list(self._all_key())
        if task.task_id not in all_ids:
            all_ids.append(task.task_id)
            self._save_id_list(self._all_key(), all_ids)

        owner_key = self._owner_key(task.owner_id)
        owner_ids = self._load_id_list(owner_key)
        if task.task_id not in owner_ids:
            owner_ids.append(task.task_id)
            self._save_id_list(owner_key, owner_ids)

    def _fetch_task(self, task_id: str) -> TaskRecord | None:
        entry = self._load_entry(task_id)
        if entry is None:
            return None
        task, created_ms = entry
        now_ms = int(self._clock() * 1000)
        if now_ms >= created_ms + task.ttl_ms:
            self._remove_task(task_id)
            return None
        return task

    def _iter_tasks(self, *, owner_id: str | None = None) -> list[TaskRecord]:
        owner_key = self._owner_key(owner_id)
        task_ids = self._load_id_list(owner_key)
        tasks: list[TaskRecord] = []
        kept_ids: list[str] = []
        dirty = False
        for task_id in task_ids:
            task = self._fetch_task(task_id)
            if task is not None:
                tasks.append(task)
                kept_ids.append(task_id)
            else:
                dirty = True
        if dirty:
            self._save_id_list(owner_key, kept_ids)
        return tasks

    def _remove_task(self, task_id: str) -> None:
        self._store.delete(self._item_key(task_id))


__all__ = [
    "CacheMCPTaskStore",
    "MCPTaskConfig",
    "MCPTaskStatus",
    "MCPTaskStore",
    "TaskLookupError",
    "TaskRecord",
    "TaskStateError",
]
