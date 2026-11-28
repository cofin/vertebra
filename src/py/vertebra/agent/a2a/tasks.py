"""Atomic A2A task and message reservation operations."""

from __future__ import annotations

import secrets
import time
from collections.abc import Callable
from datetime import UTC, datetime
from threading import RLock

import msgspec

from vertebra.agent.a2a.models import TERMINAL_A2A_STATES, Message, Task, TaskStatus, TextPart
from vertebra.agent.core.cursor import paginate_sequence
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCError, JSONRPCException

TASK_NOT_FOUND = -32001
TASK_NOT_CANCELABLE = -32002
UNSUPPORTED_OPERATION = -32004

type MessageKey = tuple[str, str | None, str]
type CancellationListener = Callable[[Task, object | None], None]


class TaskReservation(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """A message's assigned task and immutable outcome once work settles."""

    key: MessageKey
    request_digest: bytes
    task: Task
    expires_at: float
    settled: bool = False


def task_not_found(task_id: str) -> JSONRPCException:
    """Return the same error for unknown tasks and tasks owned by other callers."""
    return JSONRPCException(JSONRPCError(code=TASK_NOT_FOUND, message=f"Task '{task_id}' not found"))


class A2ATaskStore:
    """Retain bounded owner-scoped tasks and atomically claim message processing."""

    atomic_operations = True

    def __init__(self, max_tasks: int = 10000, ttl_seconds: int = 86400) -> None:
        self.max_tasks = max_tasks
        self.ttl_seconds = ttl_seconds
        self._lock = RLock()
        self._tasks: dict[str, tuple[Task, str, float]] = {}
        self._messages: dict[MessageKey, TaskReservation] = {}
        self._active: dict[str, MessageKey] = {}
        self._cancel_listeners: dict[str, CancellationListener] = {}
        self._event_sequence = 0

    def save(self, task: Task, owner_id: str) -> None:
        """Store a compatibility task record while preserving owner and terminal state."""
        with self._lock:
            self._evict_expired()
            entry = self._find(task.task_id)
            if entry is not None:
                existing, stored_owner = entry
                if stored_owner != owner_id:
                    raise task_not_found(task.task_id)
                if existing.status.state in TERMINAL_A2A_STATES:
                    return
            elif len(self._tasks) >= self.max_tasks:
                self._make_space()
            self._tasks[task.task_id] = (task, owner_id, self._now())

    def get(self, task_id: str, owner_id: str) -> Task:
        """Retrieve a task owned by the caller."""
        with self._lock:
            entry = self._find(task_id)
            if entry is None or entry[1] != owner_id:
                raise task_not_found(task_id)
            return entry[0]

    def owned_tasks(self, owner_id: str) -> tuple[Task, ...]:
        """Take a snapshot of all unexpired tasks owned by one caller."""
        with self._lock:
            self._evict_expired()
            return tuple(task for task, stored_owner, _ in self._tasks.values() if stored_owner == owner_id)

    def list(self, owner_id: str, limit: int = 50, cursor: str | None = None) -> tuple[tuple[Task, ...], str | None]:
        """Paginate an owner's tasks in the legacy task identifier order."""
        tasks = sorted(self.owned_tasks(owner_id), key=lambda task: task.task_id)
        page = paginate_sequence(tasks, cursor=cursor, page_size=limit)
        return page.items, page.next_cursor

    def reserve(
        self,
        message: Message,
        owner_id: str,
        request_digest: bytes,
        *,
        allow_client_task_id: bool = False,
    ) -> tuple[TaskReservation, bool]:
        """Claim a message, validating ownership before any task mutation."""
        with self._lock:
            self._evict_expired()
            existing = self._find(message.task_id) if message.task_id else None
            if message.task_id and (
                (existing is None and not allow_client_task_id) or (existing is not None and existing[1] != owner_id)
            ):
                raise task_not_found(message.task_id)
            previous = existing[0] if existing is not None else None
            context_id = previous.context_id if previous is not None else message.context_id
            if previous is not None and message.context_id and message.context_id != context_id:
                raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Task and message contexts differ"))

            key = (owner_id, context_id, message.message_id)
            duplicate = self._messages.get(key)
            if duplicate is not None:
                if duplicate.request_digest != request_digest:
                    raise JSONRPCException(
                        JSONRPCError(code=INVALID_PARAMS, message="Message ID was used with different input")
                    )
                return duplicate, False

            if previous is not None:
                if previous.status.state in TERMINAL_A2A_STATES:
                    raise JSONRPCException(
                        JSONRPCError(code=UNSUPPORTED_OPERATION, message="A terminal task cannot accept a message")
                    )
                if previous.task_id in self._active:
                    raise JSONRPCException(
                        JSONRPCError(code=UNSUPPORTED_OPERATION, message="Task already has a message in progress")
                    )

            self._make_message_space()
            task_id = message.task_id or f"task-{secrets.token_hex(12)}"
            context_id = context_id or f"ctx-{secrets.token_hex(12)}"
            incoming = msgspec.structs.replace(message, task_id=task_id, context_id=context_id)
            task = Task(
                task_id=task_id,
                context_id=context_id,
                owner_id=owner_id,
                status=TaskStatus(state="working", message=incoming, timestamp=datetime.now(UTC).isoformat()),
                history=(*previous.history, incoming) if previous is not None else (incoming,),
                artifacts=previous.artifacts if previous is not None else (),
                metadata=previous.metadata if previous is not None else None,
            )
            self.save(task, owner_id)
            reservation = TaskReservation(
                key=key, request_digest=request_digest, task=task, expires_at=self._now() + self.ttl_seconds
            )
            self._messages[key] = reservation
            self._active[task_id] = key
            return reservation, True

    def message_outcome(self, key: MessageKey) -> TaskReservation | None:
        """Retrieve the current reservation result for an idempotent retry."""
        with self._lock:
            self._evict_expired()
            return self._messages.get(key)

    def finish(self, reservation: TaskReservation, task: Task) -> tuple[Task, bool]:
        """Commit the result only while this message still owns the active task."""
        with self._lock:
            owner_id = reservation.key[0]
            current = self.get(task.task_id, owner_id)
            if current.status.state in TERMINAL_A2A_STATES or self._active.get(task.task_id) != reservation.key:
                resolved = self._messages.get(reservation.key)
                return (resolved.task if resolved is not None and resolved.settled else current), False
            self.save(task, owner_id)
            self._settle(task)
            return task, True

    def next_event_id(self) -> str:
        """Allocate a replay ID unique across service handles using this store."""
        with self._lock:
            self._event_sequence += 1
            return f"evt-{self._event_sequence}"

    def watch_cancellation(self, task_id: str, owner_id: str, listener: CancellationListener) -> None:
        """Register one running executor to receive the committed cancellation."""
        with self._lock:
            task = self.get(task_id, owner_id)
            if task.status.state != "canceled":
                self._cancel_listeners[task_id] = listener
                return
        listener(task, None)

    def unwatch_cancellation(self, task_id: str, listener: CancellationListener) -> None:
        """Release the listener only when its execution still owns the registration."""
        with self._lock:
            if self._cancel_listeners.get(task_id) is listener:
                self._cancel_listeners.pop(task_id)

    def cancel(self, task_id: str, owner_id: str, *, source: object | None = None) -> Task:
        """Atomically cancel a nonterminal task and settle its current message."""
        with self._lock:
            task = self.get(task_id, owner_id)
            if task.status.state in TERMINAL_A2A_STATES:
                raise JSONRPCException(
                    JSONRPCError(
                        code=TASK_NOT_CANCELABLE,
                        message=f"Task '{task_id}' cannot be canceled from terminal state '{task.status.state}'",
                    )
                )
            cancellation = Message(
                message_id=f"msg-cancel-{secrets.token_hex(4)}",
                role="agent",
                parts=(TextPart(text="Task canceled by caller"),),
                task_id=task_id,
                context_id=task.context_id,
            )
            updated = msgspec.structs.replace(
                task,
                status=TaskStatus(state="canceled", message=cancellation, timestamp=datetime.now(UTC).isoformat()),
                history=(*task.history, cancellation),
            )
            self.save(updated, owner_id)
            self._settle(updated)
            listener = self._cancel_listeners.pop(task_id, None)
        if listener is not None:
            listener(updated, source)
        return updated

    def _find(self, task_id: str) -> tuple[Task, str] | None:
        entry = self._tasks.get(task_id)
        if entry is None:
            return None
        task, owner_id, updated = entry
        if task_id not in self._active and updated + self.ttl_seconds <= self._now():
            self._tasks.pop(task_id, None)
            return None
        return task, owner_id

    def _settle(self, task: Task) -> None:
        key = self._active.pop(task.task_id, None)
        if key is not None and (reservation := self._messages.get(key)) is not None:
            self._messages[key] = msgspec.structs.replace(
                reservation, task=task, settled=True, expires_at=self._now() + self.ttl_seconds
            )

    def _now(self) -> float:
        return time.time()

    def _evict_expired(self) -> None:
        now = self._now()
        expired_tasks = [
            task_id
            for task_id, (_, _, updated) in self._tasks.items()
            if task_id not in self._active and updated + self.ttl_seconds <= now
        ]
        for task_id in expired_tasks:
            self._tasks.pop(task_id)
        expired_messages = [
            key for key, record in self._messages.items() if record.settled and record.expires_at <= now
        ]
        for key in expired_messages:
            self._messages.pop(key)

    def _make_space(self) -> None:
        oldest = min(
            (task_id for task_id in self._tasks if task_id not in self._active),
            key=lambda task_id: self._tasks[task_id][2],
            default=None,
        )
        if oldest is None:
            raise JSONRPCException(JSONRPCError(code=UNSUPPORTED_OPERATION, message="Task store is at capacity"))
        self._tasks.pop(oldest)

    def _make_message_space(self) -> None:
        if len(self._messages) < self.max_tasks:
            return
        oldest = min(
            (key for key, record in self._messages.items() if record.settled),
            key=lambda key: self._messages[key].expires_at,
            default=None,
        )
        if oldest is None:
            raise JSONRPCException(JSONRPCError(code=UNSUPPORTED_OPERATION, message="Message store is at capacity"))
        self._messages.pop(oldest)
