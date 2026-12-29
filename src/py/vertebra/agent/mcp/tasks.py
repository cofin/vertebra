"""Durable async tasks management for Model Context Protocol (MCP) 2026-07-28.

This module provides TaskRecord and MCPTaskStore implementing io.modelcontextprotocol/tasks
with owner isolation, TTL expiry, and background queue lane integration.
"""

import asyncio
import contextlib
import hashlib
import heapq
import logging
import math
import secrets
import threading
import time
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal, cast, overload

import msgspec

from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.cursor import decode_cursor, encode_cursor, paginate_sequence
from vertebra.agent.core.jsonrpc import INTERNAL_ERROR, INVALID_PARAMS, JSONRPCError, JSONRPCException
from vertebra.agent.core.sse import SseFrame, SseStreamBroker
from vertebra.agent.core.validation import require_positive_finite, require_positive_int
from vertebra.agent.mcp._cache_index import (
    CLAIM_LEASE_S,
    CLAIM_WRITE_WINDOW_S,
    CacheSlotIndex,
    SlotPosition,
    claim_revision,
)
from vertebra.agent.mcp.extensions import ExtensionBinding
from vertebra.agent.mcp.middleware import _clone_json
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION
from vertebra.agent.mcp.mrtr import MCPInputRequest, check_request, check_response
from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.cache import AsyncCacheStore
from vertebra.cache.keys import resolve_relative_key_prefix
from vertebra.framework.queues.base import TaskDef, TaskLane
from vertebra.utils.concurrency import fail_after, move_on_after
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from vertebra.framework.queues.service import QueueService

__all__ = [
    "MCP_TASKS_EXTENSION",
    "CacheMCPTaskStore",
    "MCPTaskConfig",
    "MCPTaskStatus",
    "MCPTaskStore",
    "TaskLookupError",
    "TaskRecord",
    "TaskStateError",
    "TasksBinding",
]

MCPTaskStatus = Literal["working", "input_required", "completed", "failed", "cancelled"]
_UNSCOPED_OWNER: Any = object()
_logger = logging.getLogger(__name__)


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
    revision: int = 0
    """Number of state transitions committed since creation."""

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
    max_tasks: int = 10_000
    """Maximum number of task records retained concurrently in an in-memory ``MCPTaskStore``."""

    def __post_init__(self) -> None:
        """Validate positive integer task retention, polling, and capacity limits."""
        require_positive_int(self.default_ttl_ms, "MCPTaskConfig.default_ttl_ms")
        require_positive_int(self.max_ttl_ms, "MCPTaskConfig.max_ttl_ms")
        require_positive_int(self.poll_interval_ms, "MCPTaskConfig.poll_interval_ms")
        require_positive_int(self.max_tasks, "MCPTaskConfig.max_tasks")


class MCPTaskStore:
    """Owner-scoped in-memory store managing async task records and notifications.

    Expiry is driven by a min-heap of deadlines and listing by a per-owner index in creation
    order, so no call walks every task. State is guarded by a ``threading.Lock`` held only
    across synchronous sections; status frames and waiter callbacks run after it is released.
    Transitions commit optimistically against the record they read, so subclasses that keep
    records elsewhere reuse the same state rules.
    """

    def __init__(
        self,
        config: MCPTaskConfig | None = None,
        queue_service: "QueueService | None" = None,
        telemetry: AgentTelemetryRecorder | None = None,
        stream_broker: SseStreamBroker | None = None,
        _clock: Callable[[], float] | None = None,
        *,
        max_tasks: int | None = None,
    ) -> None:
        self.config = config if config is not None else MCPTaskConfig()
        resolved_max = (
            self.config.max_tasks if max_tasks is None else require_positive_int(max_tasks, "MCPTaskStore.max_tasks")
        )
        self._max_tasks = resolved_max
        self.queue_service = queue_service
        self.telemetry = telemetry if telemetry is not None else AgentTelemetryRecorder()
        self.stream_broker = stream_broker
        self._broker_source: Callable[[], SseStreamBroker] | None = None
        self._status_listeners: tuple[Callable[[TaskRecord], None], ...] = ()
        self._clock: Callable[[], float] = _clock if _clock is not None else time.time
        self._lock = threading.Lock()
        self._tasks: dict[str, TaskRecord] = {}
        self._deadline_ms: dict[str, int] = {}
        self._expiry: list[tuple[int, str]] = []
        self._by_owner: dict[str | None, dict[str, None]] = {}
        self._waiters: dict[str, set[Callable[[], None]]] = {}

    @property
    def max_tasks(self) -> int:
        """Return the maximum number of tasks kept in memory before eviction."""
        return self._max_tasks

    @property
    def atomic_transitions(self) -> bool:
        """Whether this store can commit state changes atomically on its backing storage."""
        return True

    async def prune_expired(self) -> int:
        """Remove task records whose creation timestamp plus ttl_ms has elapsed.

        Returns:
            Number of records removed.
        """
        with self._lock:
            removed = self._locked_expire_due(self._now_ms())
        self._wake_removed(removed)
        return len(removed)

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
        resolved_lane = cast("TaskLane", lane)
        if (
            callable(getattr(self.queue_service, "register", None))
            and isinstance(getattr(self.queue_service, "registered_tasks", None), dict)
            and task_name not in self.queue_service.registered_tasks
        ):
            self.queue_service.register(TaskDef(name=task_name, fn=runner, lane=resolved_lane))
        return await maybe_await(
            self.queue_service.enqueue(
                task_name,
                task_id=task_id,
                lane=resolved_lane,
                idempotency_key=task_id,
                **kwargs,
            )
        )

    async def create(
        self,
        tool_name: str,
        owner_id: str | None,
        ttl_ms: int | None = None,
        poll_interval_ms: int | None = None,
        *,
        notification_session: str | None = None,
    ) -> TaskRecord:
        """Create and persist a new task record in working state.

        Raises:
            ValueError: When the retention or poll interval is not positive.
        """
        requested_ttl = self.config.default_ttl_ms if ttl_ms is None else require_positive_int(ttl_ms, "ttl_ms")
        poll_interval = (
            self.config.poll_interval_ms
            if poll_interval_ms is None
            else require_positive_int(poll_interval_ms, "poll_interval_ms")
        )
        now_ms = self._now_ms()
        now = self._now_iso()
        task = TaskRecord(
            task_id=f"task_{secrets.token_hex(16)}",
            owner_id=owner_id,
            tool_name=tool_name,
            status="working",
            created_at_iso=now,
            last_updated_at_iso=now,
            ttl_ms=min(requested_ttl, self.config.max_ttl_ms),
            poll_interval_ms=poll_interval,
            notification_session=notification_session,
        )
        await self._insert(task, now_ms)
        self._emit_status(task)
        return task

    @overload
    async def get(self, task_id: str) -> TaskRecord: ...

    @overload
    async def get(self, task_id: str, owner_id: str | None) -> TaskRecord: ...

    async def get(self, task_id: str, owner_id: str | None = _UNSCOPED_OWNER) -> TaskRecord:
        """Retrieve a task record enforcing owner isolation.

        Raises:
            TaskLookupError: When the task is unknown, expired, or owned by another caller.
        """
        task = await self._load(task_id)
        if task is None or (owner_id is not _UNSCOPED_OWNER and task.owner_id != owner_id):
            raise TaskLookupError(f"Task '{task_id}' not found")
        return task

    async def list_for_owner(
        self,
        owner_id: str | None,
        cursor: str | None = None,
        limit: int = 50,
    ) -> tuple[list[TaskRecord], str | None]:
        """List tasks matching owner_id newest first using cursor pagination."""
        with self._lock:
            removed = self._locked_expire_due(self._now_ms())
            ids = list(reversed(self._by_owner.get(owner_id, {})))
            page = paginate_sequence(ids, cursor=cursor, page_size=limit)
            tasks = [self._tasks[task_id] for task_id in page.items]
        self._wake_removed(removed)
        return tasks, page.next_cursor

    async def wait_for_result(
        self,
        task_id: str,
        owner_id: str | None = None,
        timeout_s: float | None = 30.0,
        *,
        stop_on_input_required: bool = True,
    ) -> TaskRecord:
        """Wait until a task reaches a terminal state or optionally requires input."""

        async def _wait() -> TaskRecord:
            delay = _FIRST_POLL_S
            while True:
                task = await self.get(task_id, owner_id)
                if task.is_terminal or (stop_on_input_required and task.status == "input_required"):
                    return task
                await self._wait_for_change(task, delay)
                delay = min(delay * 2, max(_FIRST_POLL_S, task.poll_interval_ms / 1000))

        if timeout_s is None:
            return await _wait()
        validated_timeout = require_positive_finite(timeout_s, "timeout_s")
        async with fail_after(validated_timeout):
            return await _wait()

    async def wait_for_input(self, task_id: str, owner_id: str | None, *, timeout_s: float = 30.0) -> dict[str, Any]:
        """Wait for the outstanding input round to clear, or fail if the task ends."""
        validated_timeout = require_positive_finite(timeout_s, "timeout_s")
        delay = _FIRST_POLL_S
        async with fail_after(validated_timeout):
            while True:
                task = await self.get(task_id, owner_id)
                if task.is_terminal:
                    raise TaskStateError(f"Task {task_id} ended before input was available")
                if task.status == "working" and task.inputs_received:
                    return cast("dict[str, Any]", _clone_json(task.inputs_received))
                await self._wait_for_change(task, delay)
                delay = min(delay * 2, max(_FIRST_POLL_S, task.poll_interval_ms / 1000))

    async def require_input(
        self,
        task_id: str,
        input_requests: dict[str, dict[str, Any]],
        status_message: str | None = None,
    ) -> TaskRecord:
        """Publish a new input round with task-lifetime-unique request keys."""
        if not input_requests or any(not key for key in input_requests):
            raise TaskStateError("MCP task input requests require nonempty keys")

        def rule(current: TaskRecord) -> dict[str, Any]:
            if current.status != "working":
                raise TaskStateError(f"Cannot require input while task {task_id} is '{current.status}'")
            if (current.inputs_received or {}).keys() & input_requests.keys():
                raise TaskStateError("MCP task input request keys cannot be reused")
            return {
                "status": "input_required",
                "status_message": status_message or "Additional input required",
                "input_requests": _clone_json(input_requests),
            }

        return await self._transition(task_id, _UNSCOPED_OWNER, rule)

    async def submit_input(
        self,
        task_id: str,
        owner_id: str | None,
        inputs: dict[str, Any],
    ) -> TaskRecord:
        """Resume a session-revision waiting task with its application-defined input values."""

        def rule(current: TaskRecord) -> dict[str, Any]:
            if current.status != "input_required":
                raise TaskStateError(f"Task {task_id} is in status '{current.status}', expected 'input_required'")
            return {
                "status": "working",
                "status_message": "Input received; resuming execution",
                "input_requests": None,
                "inputs_received": {**(current.inputs_received or {}), **_clone_json(inputs)},
            }

        return await self._transition(task_id, owner_id, rule)

    async def submit_input_responses(
        self,
        task_id: str,
        owner_id: str | None,
        responses: Mapping[str, Any],
        validate: Callable[[dict[str, Any], Any], dict[str, Any]],
    ) -> TaskRecord:
        """Apply responses to currently outstanding keys as one owner-scoped transition."""

        def rule(current: TaskRecord) -> dict[str, Any] | None:
            if current.status != "input_required":
                return None
            remaining = dict(current.input_requests or {})
            matching = responses.keys() & remaining.keys()
            if not matching:
                return None
            accepted = {key: validate(remaining.pop(key), responses[key]) for key in matching}
            return {
                "status": "input_required" if remaining else "working",
                "status_message": "Additional input required" if remaining else "Input received; resuming execution",
                "input_requests": remaining or None,
                "inputs_received": {**(current.inputs_received or {}), **_clone_json(accepted)},
            }

        return await self._transition(task_id, owner_id, rule)

    async def cancel(
        self,
        task_id: str,
        owner_id: str | None = None,
        reason: str | None = None,
    ) -> TaskRecord:
        """Cancel an owned task unless work already reached a terminal state."""
        return (await self.cancel_if_active(task_id, owner_id, reason))[0]

    async def cancel_if_active(
        self,
        task_id: str,
        owner_id: str | None = None,
        reason: str | None = None,
    ) -> tuple[TaskRecord, bool]:
        """Return the final task and whether this request won the cancellation."""
        won: list[bool] = []

        def rule(current: TaskRecord) -> dict[str, Any] | None:
            won.clear()
            if current.is_terminal:
                return None
            won.append(True)
            return {
                "status": "cancelled",
                "status_message": reason or "Task cancelled by client",
                "input_requests": None,
                "result": None,
                "error": None,
            }

        updated = await self._transition(task_id, owner_id, rule)
        return updated, bool(won)

    async def complete(self, task_id: str, result: dict[str, Any]) -> TaskRecord:
        """Commit a completed tool result unless the task already reached a terminal state."""
        return await self._transition(
            task_id,
            _UNSCOPED_OWNER,
            lambda current: (
                None
                if current.is_terminal
                else {
                    "status": "completed",
                    "status_message": "Completed successfully",
                    "input_requests": None,
                    "result": _clone_json(result),
                    "error": None,
                }
            ),
        )

    async def fail(
        self,
        task_id: str,
        error: dict[str, Any],
        *,
        result: dict[str, Any] | None = None,
    ) -> TaskRecord:
        """Commit a JSON-RPC failure unless the task already reached a terminal state."""
        return await self._transition(
            task_id,
            _UNSCOPED_OWNER,
            lambda current: (
                None
                if current.is_terminal
                else {
                    "status": "failed",
                    "status_message": str(error.get("message") or "Task execution failed"),
                    "input_requests": None,
                    "result": _clone_json(result) if result is not None else None,
                    "error": _clone_json(error),
                }
            ),
        )

    def bind_stream_broker(self, source: Callable[[], SseStreamBroker]) -> None:
        """Read the status-notification broker from ``source`` when no broker was given.

        ``MCPCore`` binds its lazily resolved broker here, so status frames reach the
        transport the core selects on first use.
        """
        self._broker_source = source

    def add_status_listener(self, listener: Callable[[TaskRecord], None]) -> None:
        """Register a callback invoked once for each created or committed task record."""
        with self._lock:
            if listener not in self._status_listeners:
                self._status_listeners = (*self._status_listeners, listener)

    def remove_status_listener(self, listener: Callable[[TaskRecord], None]) -> None:
        """Unregister a previously registered task status callback if present."""
        with self._lock:
            if listener in self._status_listeners:
                self._status_listeners = tuple(item for item in self._status_listeners if item != listener)

    async def _transition(self, task_id: str, owner_id: Any, rule: "_TransitionRule") -> TaskRecord:
        """Apply ``rule`` to the stored record and commit the change against the record read.

        Raises:
            TaskLookupError: When the task is unknown, expired, or owned by another caller.
            TaskStateError: When ``rule`` rejects the state, or the record changes during
                three consecutive attempts.
        """
        for _ in range(_TRANSITION_ATTEMPTS):
            current = await self.get(task_id, owner_id)
            changes = rule(current)
            if changes is None:
                return current
            updated = msgspec.structs.replace(
                current, last_updated_at_iso=self._now_iso(), revision=current.revision + 1, **changes
            )
            if await self._commit(current, updated):
                self._wake_waiters(task_id)
                self._emit_status(updated)
                return updated
        msg = f"MCP task {task_id!r} changed during {_TRANSITION_ATTEMPTS} consecutive transition attempts"
        raise TaskStateError(msg)

    async def _insert(self, task: TaskRecord, created_ms: int) -> None:
        """Store a new record, evicting completed then oldest entries past ``max_tasks``."""
        deadline = created_ms + task.ttl_ms
        with self._lock:
            removed = self._locked_expire_due(created_ms)
            while len(self._tasks) >= self._max_tasks:
                victim = next((tid for tid, rec in self._tasks.items() if rec.is_terminal), None)
                if victim is None:
                    victim = next(iter(self._tasks))
                removed.append(self._locked_remove(victim))
            self._tasks[task.task_id] = task
            self._deadline_ms[task.task_id] = deadline
            heapq.heappush(self._expiry, (deadline, task.task_id))
            if len(self._expiry) > 2 * len(self._tasks) + 16:
                self._expiry[:] = [(dl, tid) for tid, dl in self._deadline_ms.items()]
                heapq.heapify(self._expiry)
            self._by_owner.setdefault(task.owner_id, {})[task.task_id] = None
        self._wake_removed(removed)

    async def _load(self, task_id: str) -> TaskRecord | None:
        """Return the live record for ``task_id``, removing it when its deadline has passed."""
        removed: list[set[Callable[[], None]]] = []
        with self._lock:
            task = self._tasks.get(task_id)
            if task is not None and self._now_ms() >= self._deadline_ms[task_id]:
                removed.append(self._locked_remove(task_id))
                task = None
        self._wake_removed(removed)
        return task

    async def _commit(self, current: TaskRecord, updated: TaskRecord) -> bool:
        """Store ``updated`` when the stored record is still ``current``."""
        with self._lock:
            if self._tasks.get(current.task_id) is not current:
                return False
            self._tasks[current.task_id] = updated
        return True

    async def _wait_for_change(self, previous: TaskRecord, delay: float) -> None:
        """Wait until ``previous`` changes in this process or its lifetime ends.

        Args:
            previous: Record the caller last read.
            delay: Poll delay for subclasses whose records change in other processes.
        """
        _ = delay
        await self._await_wake(previous.task_id, math.inf, previous=previous)

    async def _await_wake(self, task_id: str, timeout_s: float, *, previous: TaskRecord | None = None) -> None:
        """Register a waiter for ``task_id`` and wait for it at most ``timeout_s`` seconds.

        Args:
            task_id: Task whose next change wakes the waiter.
            timeout_s: Longest wait in seconds.
            previous: Record the caller last read. When set, the waiter is registered only while
                the stored record is still ``previous``, in the locked section that checks it, so
                a commit from another thread or loop cannot land between the check and the
                registration. The wait also ends at the record's deadline.
        """
        event = asyncio.Event()
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            wake = event.set
        else:

            def wake() -> None:
                with contextlib.suppress(RuntimeError):
                    loop.call_soon_threadsafe(event.set)

        now_ms = self._now_ms()
        with self._lock:
            if previous is not None:
                if self._tasks.get(task_id) is not previous:
                    return
                timeout_s = min(timeout_s, max(0.001, (self._deadline_ms[task_id] - now_ms) / 1000))
            callbacks = self._waiters.setdefault(task_id, set())
            callbacks.add(wake)
        try:
            async with move_on_after(timeout_s):
                await event.wait()
        finally:
            with self._lock:
                callbacks.discard(wake)
                if not callbacks and self._waiters.get(task_id) is callbacks:
                    self._waiters.pop(task_id, None)

    def _wake_waiters(self, task_id: str) -> None:
        with self._lock:
            callbacks = self._waiters.pop(task_id, ())
        for wake in callbacks:
            wake()

    @staticmethod
    def _wake_removed(removed: list[set[Callable[[], None]]]) -> None:
        for callbacks in removed:
            for wake in callbacks:
                wake()

    def _locked_expire_due(self, now_ms: int) -> list[set[Callable[[], None]]]:
        """Pop due heap entries and remove their tasks; the lock must be held.

        A popped entry whose deadline differs from the task's recorded deadline is stale and
        ignored.

        Returns:
            Waiter callbacks of removed tasks, to be called after the lock is released.
        """
        removed: list[set[Callable[[], None]]] = []
        expiry = self._expiry
        while expiry and expiry[0][0] <= now_ms:
            deadline, task_id = heapq.heappop(expiry)
            if self._deadline_ms.get(task_id) == deadline:
                removed.append(self._locked_remove(task_id))
        return removed

    def _locked_remove(self, task_id: str) -> set[Callable[[], None]]:
        """Remove one task from every index; the lock must be held."""
        task = self._tasks.pop(task_id, None)
        self._deadline_ms.pop(task_id, None)
        if task is not None:
            owned = self._by_owner.get(task.owner_id)
            if owned is not None:
                owned.pop(task_id, None)
                if not owned:
                    del self._by_owner[task.owner_id]
        return self._waiters.pop(task_id, set())

    def _now_ms(self) -> int:
        return int(self._clock() * 1000)

    def _now_iso(self) -> str:
        return datetime.fromtimestamp(self._clock(), tz=UTC).isoformat()

    def _emit_status(self, task: TaskRecord) -> None:
        for listener in self._status_listeners:
            try:
                listener(task)
            except Exception:
                _logger.exception("MCP task status listener failed for task %s", task.task_id)
        if task.notification_session is None:
            return
        broker = self.stream_broker
        if broker is None and self._broker_source is not None:
            broker = self._broker_source()
        if broker is not None:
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
            broker.publish(task.notification_session, SseFrame(event="notifications/tasks/status", data=payload))


class CacheMCPTaskStore(MCPTaskStore):
    """Distributed owner-scoped MCP task store backed by AsyncCacheStore.

    Each task is one cache item that expires with the task. Owners are listed through a
    :class:`CacheSlotIndex` appended once per task, and every transition claims the next
    ``revision`` with :func:`claim_revision` and follows its lease steps, so workers that
    share a cache keep every task and order concurrent transitions. A waiter in the process
    that commits a transition wakes at once; a waiter for a task changed by another worker
    polls with a delay that doubles from 20 ms to the task's ``poll_interval_ms``.
    """

    def __init__(
        self,
        store: AsyncCacheStore | None = None,
        *,
        cache_url: str = "memory://",
        key_prefix: str = "vtb:mcp:task:",
        config: MCPTaskConfig | None = None,
        queue_service: "QueueService | None" = None,
        telemetry: AgentTelemetryRecorder | None = None,
        stream_broker: SseStreamBroker | None = None,
        _clock: Callable[[], float] | None = None,
    ) -> None:
        """Bind the task store to a cache store.

        Args:
            store: Cache store to use; one is created from ``cache_url`` when omitted.
            cache_url: Backend URL of the cache store created when ``store`` is omitted.
            key_prefix: Namespace of this store's keys inside the cache store.
            config: Task retention and polling options.
            queue_service: Queue service that runs promoted tool tasks.
            telemetry: Telemetry recorder.
            stream_broker: Broker that receives task status frames.
            _clock: Callable returning Unix seconds. A ``store`` passed in must expire
                entries on the same clock. When given, it also measures revision claim
                leases, which otherwise run on ``time.monotonic``.
        """
        super().__init__(
            config=config,
            queue_service=queue_service,
            telemetry=telemetry,
            stream_broker=stream_broker,
            _clock=_clock,
        )
        self.key_prefix = key_prefix
        self._lease_clock: Callable[[], float] = _clock if _clock is not None else time.monotonic
        self._owns_store = store is None
        self._store: AsyncCacheStore = (
            store if store is not None else AsyncCacheStore(cache_url, key_prefix=key_prefix, _clock=_clock)
        )
        self._relative_prefix = resolve_relative_key_prefix(self._store, key_prefix, owns_store=self._owns_store)
        self._atomic_transitions = self._store.scheme not in _OBJECT_STORE_SCHEMES

    @property
    def atomic_transitions(self) -> bool:
        """Whether the backing cache offers atomic ``add`` and ``incr``; false for object stores."""
        return self._atomic_transitions

    async def prune_expired(self) -> int:
        """Return 0; cache item lifetimes remove expired records."""
        return 0

    async def list_for_owner(
        self,
        owner_id: str | None,
        cursor: str | None = None,
        limit: int = 50,
    ) -> tuple[list[TaskRecord], str | None]:
        """List live tasks of ``owner_id`` newest first from the owner index."""
        index = self._owner_index(owner_id)
        after = _decode_position(cursor) if cursor is not None else None
        found: list[tuple[SlotPosition, TaskRecord]] = []
        exhausted = False
        while len(found) <= limit and not exhausted:
            wanted = limit + 1 - len(found)
            members = await index.members(after=after, limit=wanted)
            exhausted = len(members) < wanted
            if not members:
                break
            after = members[-1][0]
            keys = [self._item_key(task_id) for _, task_id in members]
            values = await self._store.get_many(keys)
            now_ms = self._now_ms()
            for (position, _), key in zip(members, keys, strict=True):
                raw = values.get(key)
                if raw is None:
                    continue
                stored = _decode_stored(raw)
                if stored.task.owner_id == owner_id and now_ms < stored.created_at_ms + stored.task.ttl_ms:
                    found.append((position, stored.task))
        page = found[:limit]
        next_cursor = _encode_position(page[-1][0]) if len(found) > limit and page else None
        return [task for _, task in page], next_cursor

    async def aclose(self) -> None:
        """Release the backing AsyncCacheStore if owned by this task store."""
        if self._owns_store:
            await self._store.aclose()

    async def _insert(self, task: TaskRecord, created_ms: int) -> None:
        await self._store.set(
            self._item_key(task.task_id),
            encode_json_bytes(_StoredTask(task, created_ms)),
            ttl=task.ttl_ms / 1000.0,
        )
        await self._owner_index(task.owner_id).append(task.task_id)

    async def _load(self, task_id: str) -> TaskRecord | None:
        stored = await self._load_stored(task_id)
        return stored.task if stored is not None else None

    async def _commit(self, current: TaskRecord, updated: TaskRecord) -> bool:
        """Store ``updated`` through the four lease steps of :func:`claim_revision`."""
        item_key = self._item_key(current.task_id)
        created_ms = datetime.fromisoformat(current.created_at_iso).timestamp() * 1000
        remaining = (created_ms + current.ttl_ms - self._now_ms()) / 1000.0
        if remaining <= 0:
            return False
        claimed_at = self._lease_clock()
        if not await claim_revision(self._store, item_key, updated.revision, ttl=remaining):
            return False
        stored = await self._load_stored(current.task_id)
        if stored is None or stored.task.revision != current.revision:
            return False
        remaining = (stored.created_at_ms + stored.task.ttl_ms - self._now_ms()) / 1000.0
        if remaining <= 0 or self._lease_clock() - claimed_at >= CLAIM_WRITE_WINDOW_S:
            return False
        await self._store.set(item_key, encode_json_bytes(_StoredTask(updated, stored.created_at_ms)), ttl=remaining)
        return self._lease_clock() - claimed_at < CLAIM_LEASE_S

    async def _wait_for_change(self, previous: TaskRecord, delay: float) -> None:
        """Wait for a local wake-up or ``delay`` seconds, whichever comes first."""
        await self._await_wake(previous.task_id, delay)

    async def _load_stored(self, task_id: str) -> "_StoredTask | None":
        raw = await self._store.get(self._item_key(task_id))
        if raw is None:
            return None
        stored = _decode_stored(raw)
        if self._now_ms() >= stored.created_at_ms + stored.task.ttl_ms:
            return None
        return stored

    def _item_key(self, task_id: str) -> str:
        return f"{self._relative_prefix}item:{task_id}"

    def _owner_index(self, owner_id: str | None) -> CacheSlotIndex:
        digest = hashlib.sha256((owner_id if owner_id is not None else "__anonymous__").encode("utf-8")).hexdigest()
        return CacheSlotIndex(
            self._store,
            f"{self._relative_prefix}owner:{digest[:32]}",
            horizon_s=self.config.max_ttl_ms / 1000.0,
            clock=self._clock,
        )


_TRANSITION_ATTEMPTS = 3
_FIRST_POLL_S = 0.02
_OBJECT_STORE_SCHEMES = frozenset({"s3", "gs", "az", "r2", "oci", "file"})
_SLOT_BITS = 32

type _TransitionRule = Callable[[TaskRecord], dict[str, Any] | None]


class _StoredTask(msgspec.Struct, frozen=True):
    """Cache value of one task: the record and its creation time in milliseconds."""

    task: TaskRecord
    created_at_ms: int


def _decode_stored(raw: bytes) -> _StoredTask:
    stored: _StoredTask = decode_json(raw, type=_StoredTask)
    return stored


def _encode_position(position: SlotPosition) -> str:
    return encode_cursor((position.bucket << _SLOT_BITS) | position.slot)


def _decode_position(cursor: str) -> SlotPosition:
    value = decode_cursor(cursor)
    return SlotPosition(value >> _SLOT_BITS, value & ((1 << _SLOT_BITS) - 1))


MCP_TASKS_EXTENSION = "io.modelcontextprotocol/tasks"
_TASKS_BINDING_SOURCE = (
    "https://github.com/modelcontextprotocol/ext-tasks/blob/"
    "cc9aaac1047a9440b07486e38f37060bbebeef4c/schema/2026-07-28/schema.json"
)


class TasksBinding:
    """Project caller-owned task operations onto the dated beta wire contract."""

    def __init__(
        self,
        store: MCPTaskStore,
        *,
        cancel_execution: Callable[[str, str | None], Awaitable[None] | None] | None = None,
    ) -> None:
        if not store.config.enabled:
            raise ValueError("MCP Tasks requires an enabled task store")
        if not store.atomic_transitions:
            raise ValueError("MCP Tasks requires a store with atomic transitions")
        self.store = store
        self._cancel_execution = cancel_execution

    def binding(self) -> ExtensionBinding:
        """Declare the released operation shapes and task-ID routing header."""
        methods = {"tasks/get": self.get, "tasks/update": self.update, "tasks/cancel": self.cancel}
        return ExtensionBinding(
            identifier=MCP_TASKS_EXTENSION,
            revision=MCP_PROTOCOL_VERSION,
            source=_TASKS_BINDING_SOURCE,
            methods=methods,
            routing_targets=dict.fromkeys(methods, "taskId"),
            format_task=self.format_created,
        )

    @staticmethod
    def format_created(task: TaskRecord) -> dict[str, Any]:
        """Return a task handle after the store has committed its creation."""
        return {"resultType": "task", **_binding_task_fields(task)}

    async def get(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """Return the wire projection of the current task state and its matching payload."""
        try:
            task = await self.store.get(_require_binding_task_id(params), context.identity.owner_key())
        except TaskLookupError:
            raise _missing_binding_task() from None
        result = {"resultType": "complete", **_binding_task_fields(task)}
        if task.status == "input_required":
            result["inputRequests"] = task.input_requests or {}
        elif task.status == "completed":
            final = dict(task.result or {})
            final.setdefault("resultType", "complete")
            result["result"] = final
        elif task.status == "failed":
            error = dict(task.error or {})
            if type(error.get("code")) is not int:
                error["code"] = INTERNAL_ERROR
            if not isinstance(error.get("message"), str):
                error["message"] = "Task execution failed"
            result["error"] = error
        return result

    async def update(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """Accept currently outstanding input responses and acknowledge without a task snapshot."""
        responses = params.get("inputResponses")
        if not isinstance(responses, Mapping) or any(not isinstance(value, dict) for value in responses.values()):
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="inputResponses must contain objects"))
        raw_capabilities = context.metadata.get("mcp_client_capabilities")
        capabilities = raw_capabilities if isinstance(raw_capabilities, Mapping) else {}

        def validate(raw_request: dict[str, Any], value: Any) -> dict[str, Any]:
            try:
                request = msgspec.convert(raw_request, MCPInputRequest)
            except msgspec.ValidationError:
                raise JSONRPCException(
                    JSONRPCError(code=INTERNAL_ERROR, message="Invalid stored task input request")
                ) from None
            check_request(request, capabilities)
            return check_response(request, value)

        try:
            await self.store.submit_input_responses(
                _require_binding_task_id(params), context.identity.owner_key(), responses, validate
            )
        except TaskLookupError:
            raise _missing_binding_task() from None
        return {"resultType": "complete"}

    async def cancel(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """Acknowledge cancellation after making the intent visible to the scheduler."""
        task_id = _require_binding_task_id(params)
        try:
            _, changed = await self.store.cancel_if_active(task_id, context.identity.owner_key())
        except TaskLookupError:
            raise _missing_binding_task() from None
        if changed and self._cancel_execution is not None:
            await maybe_await(self._cancel_execution(task_id, None))
        return {"resultType": "complete"}


def _require_binding_task_id(params: Mapping[str, Any]) -> str:
    task_id = params.get("taskId")
    if not isinstance(task_id, str) or not task_id:
        raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Missing or invalid taskId"))
    return task_id


def _binding_task_fields(task: TaskRecord) -> dict[str, Any]:
    result: dict[str, Any] = {
        "taskId": task.task_id,
        "status": task.status,
        "createdAt": task.created_at_iso,
        "lastUpdatedAt": task.last_updated_at_iso,
        "ttlMs": task.ttl_ms,
        "pollIntervalMs": task.poll_interval_ms,
    }
    if task.status_message is not None:
        result["statusMessage"] = task.status_message
    return result


def _missing_binding_task() -> JSONRPCException:
    return JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Task not found"))
