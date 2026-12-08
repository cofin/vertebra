"""Cache-backed A2A task store and task pagination cursor helpers."""

from __future__ import annotations

import base64
from datetime import UTC, datetime

import msgspec

from vertebra.agent.a2a.models import Task, TaskState
from vertebra.agent.a2a.tasks import A2ATaskStore
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCError, JSONRPCException
from vertebra.cache import SyncCacheStore
from vertebra.cache._prefix import resolve_relative_key_prefix
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = ("CacheA2ATaskStore",)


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
        lower = not_before if not_before is None or not_before.tzinfo is not None else not_before.replace(tzinfo=UTC)
        keyed = sorted(
            (
                (_task_order(task), task)
                for task in self.owned_tasks(owner_id)
                if (context_id is None or task.context_id == context_id)
                and (status is None or task.status.state == status)
                and (lower is None or _task_order(task)[0] >= lower)
            ),
            key=lambda item: item[0],
            reverse=True,
        )
        if before is not None:
            bound = (before[0] if before[0].tzinfo is not None else before[0].replace(tzinfo=UTC), before[1])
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
    return timestamp if timestamp.tzinfo is not None else timestamp.replace(tzinfo=UTC)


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
    return parse_timestamp(task.status.timestamp) or datetime.min.replace(tzinfo=UTC), task.task_id
