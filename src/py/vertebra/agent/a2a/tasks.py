"""Atomic A2A task and message reservation operations."""

import base64
import itertools
import logging
import secrets
import time
from bisect import bisect_left, insort
from collections import OrderedDict
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from threading import RLock

import msgspec

from vertebra.agent.a2a.models import TERMINAL_A2A_STATES, Message, Task, TaskState, TaskStatus, TextPart
from vertebra.agent.core.cursor import paginate_sequence
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCError, JSONRPCException
from vertebra.cache import SyncCacheStore
from vertebra.cache.keys import resolve_relative_key_prefix
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = (
    "TASK_NOT_CANCELABLE",
    "TASK_NOT_FOUND",
    "UNSUPPORTED_OPERATION",
    "A2ATaskStore",
    "CacheA2ATaskStore",
    "CancellationListener",
    "MessageKey",
    "SettlementListener",
    "TaskReservation",
    "parse_task_page_token",
    "parse_timestamp",
    "task_not_found",
    "task_page_token",
)

TASK_NOT_FOUND = -32001
TASK_NOT_CANCELABLE = -32002
UNSUPPORTED_OPERATION = -32004

type MessageKey = tuple[str, str | None, str]
type CancellationListener = Callable[[Task, object | None], None]
type SettlementListener = Callable[[Task], None]
type EvictionListener = Callable[[str], None]


class TaskReservation(msgspec.Struct, frozen=True, kw_only=True):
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
    """Retain bounded owner-scoped tasks and atomically claim message processing.

    Attributes:
        atomic_operations: Whether `reserve`, `finish`, and `cancel` are atomic across every handle.
        blocking_io: Whether store calls perform network I/O.
        settlement_notifications: Whether every settlement reaches `watch_settlement` listeners.
    """

    atomic_operations = True
    blocking_io = False
    settlement_notifications = True

    def __init__(self, max_tasks: int = 10000, ttl_seconds: int = 86400) -> None:
        self.max_tasks = max_tasks
        self.ttl_seconds = ttl_seconds
        self._lock = RLock()
        self._tasks: dict[str, _TaskRecord] = {}
        self._messages: dict[MessageKey, TaskReservation] = {}
        self._active: dict[str, MessageKey] = {}
        self._evictable: OrderedDict[str, None] = OrderedDict()
        self._settled: OrderedDict[MessageKey, None] = OrderedDict()
        self._by_owner: dict[str, dict[str, None]] = {}
        self._ordered: dict[str, list[tuple[datetime, str]]] = {}
        self._event_counters: dict[str, itertools.count[int]] = {}
        self._cancel_listeners: dict[str, CancellationListener] = {}
        self._settlement_listeners: dict[str, list[SettlementListener]] = {}
        self._eviction_listeners: list[EvictionListener] = []
        self._evicted: list[str] = []

    def save(self, task: Task, owner_id: str) -> None:
        """Store a 0.3 task record while preserving owner and terminal state."""
        try:
            with self._lock:
                self._evict_expired()
                entry = self._find(task.task_id)
                if entry is not None:
                    existing, stored_owner = entry
                    if stored_owner != owner_id:
                        raise task_not_found(task.task_id)
                    if existing.status.state in TERMINAL_A2A_STATES:
                        return
                self._store_task(task, owner_id)
        finally:
            self._announce_evictions()

    def get(self, task_id: str, owner_id: str) -> Task:
        """Retrieve a task owned by the caller."""
        with self._lock:
            return self._owned(task_id, owner_id)

    def owned_tasks(self, owner_id: str) -> tuple[Task, ...]:
        """Take a snapshot of all unexpired tasks owned by one caller."""
        try:
            with self._lock:
                self._evict_expired()
                tasks = self._tasks
                return tuple(tasks[task_id].task for task_id in self._by_owner.get(owner_id, ()))
        finally:
            self._announce_evictions()

    def list(self, owner_id: str, limit: int = 50, cursor: str | None = None) -> tuple[tuple[Task, ...], str | None]:
        """Paginate an owner's tasks in task identifier order."""
        tasks = sorted(self.owned_tasks(owner_id), key=lambda task: task.task_id)
        page = paginate_sequence(tasks, cursor=cursor, page_size=limit)
        return page.items, page.next_cursor

    def task_page(
        self,
        owner_id: str,
        *,
        context_id: str | None = None,
        status: TaskState | None = None,
        not_before: datetime | None = None,
        before: tuple[datetime, str] | None = None,
        limit: int,
    ) -> tuple[tuple[Task, ...], int]:
        """Page an owner's tasks from the newest status timestamp downward.

        Args:
            owner_id: Owner whose tasks are listed.
            context_id: Keep only tasks in this context.
            status: Keep only tasks in this state.
            not_before: Keep only tasks whose status timestamp is at or after this instant.
            before: Exclusive upper bound `(status timestamp, task_id)` for the page.
            limit: Largest number of tasks to return.

        Returns:
            The page ordered by `(status timestamp, task_id)` descending, and the count of all
            tasks that pass the filters regardless of `before` and `limit`.
        """
        try:
            with self._lock:
                self._evict_expired()
                keys = self._ordered.get(owner_id)
                if not keys:
                    return (), 0
                tasks = self._tasks
                lower = bisect_left(keys, (_aware(not_before), "")) if not_before is not None else 0
                upper = len(keys) if before is None else bisect_left(keys, (_aware(before[0]), before[1]))
                filtered = context_id is not None or status is not None
                total = len(keys) - lower
                if filtered:
                    total = 0
                    for position in range(lower, len(keys)):
                        if _matches(tasks[keys[position][1]].task, context_id, status):
                            total += 1
                page: list[Task] = []
                for position in range(upper - 1, lower - 1, -1):
                    if len(page) >= limit:
                        break
                    task = tasks[keys[position][1]].task
                    if not filtered or _matches(task, context_id, status):
                        page.append(task)
                return tuple(page), total
        finally:
            self._announce_evictions()

    def reserve(
        self,
        message: Message,
        owner_id: str,
        request_digest: bytes,
        *,
        allow_client_task_id: bool = False,
    ) -> tuple[TaskReservation, bool]:
        """Claim a message, validating ownership before any task mutation."""
        try:
            with self._lock:
                self._evict_expired()
                existing = self._find(message.task_id) if message.task_id else None
                if message.task_id and (
                    (existing is None and not allow_client_task_id)
                    or (existing is not None and existing[1] != owner_id)
                ):
                    raise task_not_found(message.task_id)
                previous = existing[0] if existing is not None else None
                context_id = previous.context_id if previous is not None else message.context_id
                if previous is not None and message.context_id and message.context_id != context_id:
                    raise JSONRPCException(
                        JSONRPCError(code=INVALID_PARAMS, message="Task and message contexts differ")
                    )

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
                self._store_task(task, owner_id)
                reservation = TaskReservation(
                    key=key, request_digest=request_digest, task=task, expires_at=self._now() + self.ttl_seconds
                )
                self._messages[key] = reservation
                self._active[task_id] = key
                self._evictable.pop(task_id, None)
                return reservation, True
        finally:
            self._announce_evictions()

    def message_outcome(self, key: MessageKey) -> TaskReservation | None:
        """Retrieve the current reservation result for an idempotent retry."""
        try:
            with self._lock:
                self._evict_expired()
                return self._messages.get(key)
        finally:
            self._announce_evictions()

    def finish(self, reservation: TaskReservation, task: Task) -> tuple[Task, bool]:
        """Commit the result only while this message still owns the active task."""
        with self._lock:
            owner_id = reservation.key[0]
            current = self._owned(task.task_id, owner_id)
            if current.status.state in TERMINAL_A2A_STATES or self._active.get(task.task_id) != reservation.key:
                resolved = self._messages.get(reservation.key)
                return (resolved.task if resolved is not None and resolved.settled else current), False
            self._store_task(task, owner_id)
            listeners = self._settle(task)
        _announce_settlement(task, listeners)
        return task, True

    def next_event_id(self, task_id: str) -> str:
        """Allocate the next replay ID of one task, counted from `evt-1`.

        Only the first call for a task takes the store lock. `itertools.count` advances atomically,
        including on the free-threaded 3.14t and 3.15t builds.
        """
        counter = self._event_counters.get(task_id)
        if counter is None:
            with self._lock:
                counter = self._event_counters.setdefault(task_id, itertools.count(1))
        return f"evt-{next(counter)}"

    def watch_cancellation(self, task_id: str, owner_id: str, listener: CancellationListener) -> None:
        """Register one running executor to receive the committed cancellation."""
        with self._lock:
            task = self._owned(task_id, owner_id)
            if task.status.state != "canceled":
                self._cancel_listeners[task_id] = listener
                return
        listener(task, None)

    def unwatch_cancellation(self, task_id: str, listener: CancellationListener) -> None:
        """Release the listener only when its execution still owns the registration."""
        with self._lock:
            if self._cancel_listeners.get(task_id) is listener:
                self._cancel_listeners.pop(task_id)

    def watch_settlement(
        self, task_id: str, owner_id: str, listener: SettlementListener, *, next_message: bool = False
    ) -> None:
        """Call the listener once when the task's active message settles.

        A task with no active message calls the listener before this method returns, unless
        `next_message` is set.

        Args:
            task_id: Task to watch.
            owner_id: Owner the caller acts for.
            listener: Receives the settled task outside the store lock.
            next_message: Wait for the next settlement, by `finish` of a later message or by
                `cancel`, when the task has no active message.

        Raises:
            JSONRPCException: The task is unknown or owned by another caller.
        """
        with self._lock:
            task = self._owned(task_id, owner_id)
            if next_message or task_id in self._active:
                self._settlement_listeners.setdefault(task_id, []).append(listener)
                return
        _announce_settlement(task, (listener,))

    def unwatch_settlement(self, task_id: str, listener: SettlementListener) -> None:
        """Release a settlement listener that has not been called."""
        with self._lock:
            listeners = self._settlement_listeners.get(task_id)
            if listeners is None:
                return
            if listener in listeners:
                listeners.remove(listener)
            if not listeners:
                del self._settlement_listeners[task_id]

    def add_eviction_listener(self, listener: EvictionListener) -> None:
        """Register a listener for each task id removed by expiry or capacity."""
        with self._lock:
            self._eviction_listeners.append(listener)

    def remove_eviction_listener(self, listener: EvictionListener) -> None:
        """Release an eviction listener."""
        with self._lock:
            if listener in self._eviction_listeners:
                self._eviction_listeners.remove(listener)

    def cancel(self, task_id: str, owner_id: str, *, source: object | None = None) -> Task:
        """Atomically cancel a nonterminal task and settle its current message."""
        with self._lock:
            task = self._owned(task_id, owner_id)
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
            self._store_task(updated, owner_id)
            settlement_listeners = self._settle(updated)
            listener = self._cancel_listeners.pop(task_id, None)
        if listener is not None:
            listener(updated, source)
        _announce_settlement(updated, settlement_listeners)
        return updated

    def _find(self, task_id: str) -> tuple[Task, str] | None:
        record = self._tasks.get(task_id)
        if record is None:
            return None
        if task_id not in self._active and record.updated + self.ttl_seconds <= self._now():
            return None
        return record.task, record.owner_id

    def _owned(self, task_id: str, owner_id: str) -> Task:
        entry = self._find(task_id)
        if entry is None or entry[1] != owner_id:
            raise task_not_found(task_id)
        return entry[0]

    def _store_task(self, task: Task, owner_id: str) -> None:
        task_id = task.task_id
        order = (_status_time(task.status.timestamp), task_id)
        record = self._tasks.get(task_id)
        if record is not None and (record.owner_id != owner_id or record.order != order):
            self._unindex(record)
            record = None
        elif record is None and len(self._tasks) >= self.max_tasks:
            self._make_space()
        if record is None:
            self._by_owner.setdefault(owner_id, {})[task_id] = None
            insort(self._ordered.setdefault(owner_id, []), order)
            self._tasks[task_id] = _TaskRecord(task, owner_id, self._now(), order)
        else:
            record.task = task
            record.updated = self._now()
        if task_id not in self._active:
            self._evictable[task_id] = None
            self._evictable.move_to_end(task_id)

    def _unindex(self, record: "_TaskRecord") -> None:
        owner_id = record.owner_id
        owned = self._by_owner[owner_id]
        del owned[record.order[1]]
        keys = self._ordered[owner_id]
        del keys[bisect_left(keys, record.order)]
        if not owned:
            del self._by_owner[owner_id]
            del self._ordered[owner_id]

    def _remove(self, task_id: str) -> None:
        self._unindex(self._tasks.pop(task_id))
        self._evictable.pop(task_id, None)
        self._event_counters.pop(task_id, None)
        self._settlement_listeners.pop(task_id, None)
        if self._eviction_listeners:
            self._evicted.append(task_id)

    def _settle(self, task: Task) -> Sequence[SettlementListener]:
        task_id = task.task_id
        key = self._active.pop(task_id, None)
        if key is not None and (reservation := self._messages.get(key)) is not None:
            self._messages[key] = msgspec.structs.replace(
                reservation, task=task, settled=True, expires_at=self._now() + self.ttl_seconds
            )
            self._settled[key] = None
        if task_id in self._tasks:
            self._evictable[task_id] = None
            self._evictable.move_to_end(task_id)
        return self._settlement_listeners.pop(task_id, ())

    def _now(self) -> float:
        return time.time()

    def _evict_expired(self) -> None:
        now = self._now()
        ttl_seconds = self.ttl_seconds
        tasks = self._tasks
        evictable = self._evictable
        while evictable:
            task_id = next(iter(evictable))
            if tasks[task_id].updated + ttl_seconds > now:
                break
            self._remove(task_id)
        messages = self._messages
        settled = self._settled
        while settled:
            key = next(iter(settled))
            if messages[key].expires_at > now:
                break
            del settled[key]
            del messages[key]

    def _make_space(self) -> None:
        if not self._evictable:
            raise JSONRPCException(JSONRPCError(code=UNSUPPORTED_OPERATION, message="Task store is at capacity"))
        self._remove(next(iter(self._evictable)))

    def _make_message_space(self) -> None:
        if len(self._messages) < self.max_tasks:
            return
        if not self._settled:
            raise JSONRPCException(JSONRPCError(code=UNSUPPORTED_OPERATION, message="Message store is at capacity"))
        key, _ = self._settled.popitem(last=False)
        del self._messages[key]

    def _announce_evictions(self) -> None:
        if not self._evicted:
            return
        with self._lock:
            evicted, self._evicted = self._evicted, []
            listeners = tuple(self._eviction_listeners)
        for task_id in evicted:
            for listener in listeners:
                try:
                    listener(task_id)
                except Exception:
                    _LOGGER.exception("A2A eviction listener failed for task %s", task_id)


_LOGGER = logging.getLogger(__name__)
_EARLIEST = datetime.min.replace(tzinfo=UTC)


class _TaskRecord(msgspec.Struct):
    """A stored task with its owner, last write time, and listing position."""

    task: Task
    owner_id: str
    updated: float
    order: tuple[datetime, str]


def _announce_settlement(task: Task, listeners: Sequence[SettlementListener]) -> None:
    for listener in listeners:
        try:
            listener(task)
        except Exception:
            _LOGGER.exception("A2A settlement listener failed for task %s", task.task_id)


def _aware(value: datetime) -> datetime:
    return value if value.tzinfo is not None else value.replace(tzinfo=UTC)


def _status_time(value: str | None) -> datetime:
    return parse_timestamp(value) or _EARLIEST


def _matches(task: Task, context_id: str | None, status: TaskState | None) -> bool:
    return (context_id is None or task.context_id == context_id) and (status is None or task.status.state == status)


class CacheA2ATaskStore(A2ATaskStore):
    """Read and write cache task records across workers.

    Reservations stay process-local, so settlements made by another worker never reach this
    store's listeners. `blocking_io` is `False` only for a `memory://` cache.
    """

    atomic_operations = False
    settlement_notifications = False

    def __init__(
        self,
        store: SyncCacheStore | None = None,
        *,
        cache_url: str = "memory://",
        key_prefix: str = "vtb:a2a:task:",
        max_tasks: int = 10000,
        ttl_seconds: int = 86400,
    ) -> None:
        super().__init__(max_tasks=max_tasks, ttl_seconds=ttl_seconds)
        self.key_prefix = key_prefix
        self._owns_store = store is None
        self._store: SyncCacheStore = (
            store
            if store is not None
            else SyncCacheStore(cache_url, key_prefix=key_prefix, default_ttl=float(ttl_seconds))
        )
        self._relative_prefix = resolve_relative_key_prefix(self._store, key_prefix, owns_store=self._owns_store)
        self.blocking_io = self._store.scheme != "memory"
        self._indexed: set[tuple[str, str]] = set()

    def owned_tasks(self, owner_id: str) -> tuple[Task, ...]:
        """Read the owner index, omit foreign entries, and prune ids whose record expired."""
        owner_key = self._owner_key(owner_id)
        task_ids = self._load_id_list(owner_key)
        tasks: list[Task] = []
        present: list[str] = []
        for task_id in task_ids:
            entry = self._find(task_id)
            if entry is None:
                continue
            present.append(task_id)
            if entry[1] == owner_id:
                tasks.append(entry[0])
        if len(present) < len(task_ids):
            self._save_id_list(owner_key, present)
            with self._lock:
                self._indexed.difference_update((owner_id, task_id) for task_id in task_ids)
        return tuple(tasks)

    def task_page(
        self,
        owner_id: str,
        *,
        context_id: str | None = None,
        status: TaskState | None = None,
        not_before: datetime | None = None,
        before: tuple[datetime, str] | None = None,
        limit: int,
    ) -> tuple[tuple[Task, ...], int]:
        """Page an owner's cached tasks from the newest status timestamp downward with one sort."""
        lower = _aware(not_before) if not_before is not None else None
        keyed = sorted(
            (
                (_task_order(task), task)
                for task in self.owned_tasks(owner_id)
                if _matches(task, context_id, status) and (lower is None or _task_order(task)[0] >= lower)
            ),
            key=lambda item: item[0],
            reverse=True,
        )
        if before is not None:
            bound = (_aware(before[0]), before[1])
            page = [task for order, task in keyed if order < bound]
        else:
            page = [task for _, task in keyed]
        return tuple(page[:limit]), len(keyed)

    def close(self) -> None:
        """Release the backing SyncCacheStore if owned by this task store."""
        if self._owns_store:
            self._store.close()

    def _find(self, task_id: str) -> tuple[Task, str] | None:
        raw = self._store.get(self._item_key(task_id))
        if raw is None:
            return None
        parsed = decode_json(raw)
        if not isinstance(parsed, dict) or "task" not in parsed:
            return None
        task = msgspec.convert(parsed["task"], Task)
        stored_owner = str(parsed.get("owner_id", ""))
        return task, stored_owner

    def _store_task(self, task: Task, owner_id: str) -> None:
        """Write the task record, and add it to the owner index the first time this process sees it."""
        payload = {"task": task, "owner_id": owner_id, "updated_at": self._now()}
        self._store.set(self._item_key(task.task_id), encode_json_bytes(payload), ttl=float(self.ttl_seconds))
        indexed = (owner_id, task.task_id)
        if indexed in self._indexed:
            return
        owner_key = self._owner_key(owner_id)
        task_ids = self._load_id_list(owner_key)
        if task.task_id not in task_ids:
            task_ids.append(task.task_id)
            self._save_id_list(owner_key, task_ids)
        if len(self._indexed) >= self.max_tasks:
            self._indexed.clear()
        self._indexed.add(indexed)

    def _item_key(self, task_id: str) -> str:
        return f"{self._relative_prefix}item:{task_id}"

    def _owner_key(self, owner_id: str) -> str:
        return f"{self._relative_prefix}owner:{owner_id}"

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
        unique_ids = list(dict.fromkeys(ids))[-self.max_tasks :]
        self._store.set(key, encode_json_bytes(unique_ids), ttl=float(self.ttl_seconds))


def parse_timestamp(value: str | None) -> datetime | None:
    """Parse an ISO-8601 timestamp string into a UTC-aware datetime, returning ``None`` when invalid."""
    if value is None:
        return None
    try:
        timestamp = datetime.fromisoformat(value)
    except ValueError:
        return None
    return _aware(timestamp)


def task_page_token(scope: str, task: Task) -> str:
    """Encode a pagination cursor for ``task`` scoped to ``scope``."""
    timestamp, task_id = _task_order(task)
    data = encode_json_bytes([scope, timestamp.isoformat(), task_id])
    return base64.urlsafe_b64encode(data).decode("ascii").rstrip("=")


def parse_task_page_token(token: str, scope: str) -> tuple[datetime, str]:
    """Decode and validate a task pagination cursor against ``scope``."""
    try:
        decoded = decode_json(base64.b64decode(token + "=" * (-len(token) % 4), altchars=b"-_", validate=True))
        token_scope, timestamp, task_id = msgspec.convert(decoded, tuple[str, str, str])
        boundary = parse_timestamp(timestamp)
    except (ValueError, TypeError) as exc:
        raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Invalid task page token")) from exc
    if token_scope != scope or boundary is None or not task_id:
        raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Invalid task page token"))
    return boundary, task_id


def _task_order(task: Task) -> tuple[datetime, str]:
    return _status_time(task.status.timestamp), task.task_id
