"""Unit tests for SyncMongoDBQueueStore and AsyncMongoDBQueueStore."""

import copy
import importlib
import threading
import time
from collections.abc import Mapping, Sequence
from typing import Any, Literal, cast

import pytest

from tests._support import settle
from vertebra._vertebra import DatabaseError, IntegrityError
from vertebra.db.adapters.mongodb import (
    AsyncMongoDBDriver,
    AsyncMongoDBQueueStore,
    MongoDBConfig,
    SyncMongoDBDriver,
    SyncMongoDBQueueStore,
)
from vertebra.db.adapters.mongodb.queue import (
    AsyncMongoDBQueueStore as DirectAsyncMongoDBQueueStore,
)
from vertebra.db.adapters.mongodb.queue import (
    SyncMongoDBQueueStore as DirectSyncMongoDBQueueStore,
)
from vertebra.db.driver.capabilities import (
    AsyncQueueCancelRequestCapable,
    AsyncQueuePayloadCapable,
    AsyncQueueReleaseCapable,
    AsyncQueueStore,
    QueueEntry,
    QueueHeartbeatResult,
    QueueReservation,
    SyncQueueCancelRequestCapable,
    SyncQueuePayloadCapable,
    SyncQueueReleaseCapable,
    SyncQueueStore,
)

_STORE_CLASSES: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncMongoDBQueueStore,
    "async": AsyncMongoDBQueueStore,
}

_DRIVER_CLASSES: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncMongoDBDriver,
    "async": AsyncMongoDBDriver,
}

_STORE_PROTOCOLS: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncQueueStore,
    "async": AsyncQueueStore,
}

_RELEASE_PROTOCOLS: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncQueueReleaseCapable,
    "async": AsyncQueueReleaseCapable,
}

_CANCEL_PROTOCOLS: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncQueueCancelRequestCapable,
    "async": AsyncQueueCancelRequestCapable,
}


def _lookup_field(doc: Mapping[str, Any], path: str) -> tuple[bool, Any]:
    current: Any = doc
    for part in path.split("."):
        if not isinstance(current, Mapping) or part not in current:
            return False, None
        current = current[part]
    return True, current


def _eval_expr(doc: Mapping[str, Any], expr: Any) -> Any:
    if isinstance(expr, str) and expr.startswith("$"):
        _, val = _lookup_field(doc, expr[1:])
        return val
    if not isinstance(expr, Mapping):
        return expr
    if "$lt" in expr:
        left, right = expr["$lt"]
        lval, rval = _eval_expr(doc, left), _eval_expr(doc, right)
        return lval is not None and rval is not None and lval < rval
    if "$gt" in expr:
        left, right = expr["$gt"]
        lval, rval = _eval_expr(doc, left), _eval_expr(doc, right)
        return lval is not None and rval is not None and lval > rval
    if "$eq" in expr:
        left, right = expr["$eq"]
        return _eval_expr(doc, left) == _eval_expr(doc, right)
    if "$ne" in expr:
        left, right = expr["$ne"]
        return _eval_expr(doc, left) != _eval_expr(doc, right)
    if "$and" in expr:
        return all(bool(_eval_expr(doc, item)) for item in expr["$and"])
    if "$add" in expr:
        return sum(_eval_expr(doc, item) for item in expr["$add"])
    if "$cond" in expr:
        cond = expr["$cond"]
        if isinstance(cond, list):
            return _eval_expr(doc, cond[1]) if _eval_expr(doc, cond[0]) else _eval_expr(doc, cond[2])
        if _eval_expr(doc, cond["if"]):
            return _eval_expr(doc, cond["then"])
        return _eval_expr(doc, cond["else"])
    msg = f"Unsupported expression operator in test harness: {expr!r}"
    raise NotImplementedError(msg)


def _match_condition(doc: Mapping[str, Any], field: str, expected: Any) -> bool:
    exists, actual = _lookup_field(doc, field)
    if isinstance(expected, Mapping) and any(str(k).startswith("$") for k in expected):
        for op, target in expected.items():
            if op == "$in":
                if not exists or actual not in target:
                    return False
            elif op == "$ne":
                if exists and actual == target:
                    return False
            elif op == "$lte":
                if not exists or actual is None or actual > target:
                    return False
            elif op == "$lt":
                if not exists or actual is None or actual >= target:
                    return False
            elif op == "$gt":
                if not exists or actual is None or actual <= target:
                    return False
            elif op == "$gte":
                if not exists or actual is None or actual < target:
                    return False
            else:
                msg = f"Unsupported filter operator {op!r}"
                raise NotImplementedError(msg)
        return True
    if expected is None:
        return (not exists) or actual is None
    return exists and actual == expected


def _matches_filter(doc: Mapping[str, Any], filt: Mapping[str, Any]) -> bool:
    for key, val in filt.items():
        if key == "$and":
            if not all(_matches_filter(doc, sub) for sub in val):
                return False
        elif key == "$or":
            if not any(_matches_filter(doc, sub) for sub in val):
                return False
        elif key == "$expr":
            if not bool(_eval_expr(doc, val)):
                return False
        elif not _match_condition(doc, key, val):
            return False
    return True


def _sort_docs(docs: list[dict[str, Any]], sort_spec: Mapping[str, int]) -> list[dict[str, Any]]:
    ordered = list(docs)
    for field, direction in reversed(list(sort_spec.items())):
        ordered.sort(
            key=lambda doc: (doc.get(field) is None, doc.get(field) if doc.get(field) is not None else 0),
            reverse=int(direction) < 0,
        )
    return ordered


def _project_doc(doc: Mapping[str, Any], projection: Mapping[str, Any] | None) -> dict[str, Any]:
    if not projection:
        return copy.deepcopy(dict(doc))
    out: dict[str, Any] = {}
    if "_id" in doc and projection.get("_id", 1) != 0:
        out["_id"] = copy.deepcopy(doc["_id"])
    for key, include in projection.items():
        if include and key in doc:
            out[key] = copy.deepcopy(doc[key])
    return out


def _apply_update(doc: dict[str, Any], update: Mapping[str, Any] | Sequence[Mapping[str, Any]]) -> bool:
    before = copy.deepcopy(doc)
    if isinstance(update, list):
        for stage in update:
            if "$set" in stage:
                evaluated = {k: _eval_expr(doc, v) for k, v in stage["$set"].items()}
                doc.update(copy.deepcopy(evaluated))
        return doc != before
    if isinstance(update, Mapping):
        if "$set" in update:
            for key, val in update["$set"].items():
                doc[key] = copy.deepcopy(val)
        if "$inc" in update:
            for key, delta in update["$inc"].items():
                doc[key] = int(doc.get(key, 0)) + int(delta)
    return doc != before


class _InMemoryMongoBackend:
    """Thread-safe in-memory MongoDB command harness implementing queue commands."""

    def __init__(self, *, duplicate_key_as_write_error: bool = False) -> None:
        self._lock = threading.RLock()
        self.collections: dict[str, list[dict[str, Any]]] = {}
        self.indexes: dict[str, list[dict[str, Any]]] = {}
        self.commands: list[tuple[str | None, dict[str, Any]]] = []
        self.duplicate_key_as_write_error = duplicate_key_as_write_error
        self.closed = False
        self.command_errors: dict[str, list[dict[str, Any]]] = {}
        self.find_batch_size: int | None = None
        self._cursors: dict[int, tuple[str, list[dict[str, Any]]]] = {}
        self._next_cursor_id: int = 1

    def _unique_fields(self, collection: str) -> list[tuple[str, ...]]:
        fields: list[tuple[str, ...]] = [("_id",)]
        fields.extend(tuple(spec["key"].keys()) for spec in self.indexes.get(collection, ()) if spec.get("unique"))
        return fields

    def _check_unique(self, collection: str, candidate: Mapping[str, Any]) -> bool:
        existing_docs = self.collections.get(collection, ())
        for key_tuple in self._unique_fields(collection):
            if any(k not in candidate for k in key_tuple):
                continue
            cand_vals = tuple(candidate[k] for k in key_tuple)
            for doc in existing_docs:
                if all(k in doc for k in key_tuple) and tuple(doc[k] for k in key_tuple) == cand_vals:
                    return True
        return False

    def execute_command(self, command: Mapping[str, Any], *, database: str | None = None) -> dict[str, Any]:
        """Execute a MongoDB database command against in-memory collections."""
        with self._lock:
            cmd = copy.deepcopy(dict(command))
            self.commands.append((database, cmd))
            for key in ("findAndModify", "find", "getMore", "insert", "update", "delete", "createIndexes"):
                if key in cmd and self.command_errors.get(key):
                    return copy.deepcopy(self.command_errors[key].pop(0))
            if "createIndexes" in cmd:
                coll = str(cmd["createIndexes"])
                existing = self.indexes.setdefault(coll, [])
                existing_names = {idx["name"] for idx in existing}
                for idx in cmd["indexes"]:
                    if idx["name"] not in existing_names:
                        existing.append(idx)
                        existing_names.add(idx["name"])
                return {"ok": 1.0}

            if "insert" in cmd:
                coll = str(cmd["insert"])
                bucket = self.collections.setdefault(coll, [])
                inserted = 0
                write_errors: list[dict[str, Any]] = []
                for idx, raw_doc in enumerate(cmd["documents"]):
                    doc = copy.deepcopy(dict(raw_doc))
                    if "_id" not in doc:
                        doc["_id"] = f"oid-{len(bucket)}"
                    if self._check_unique(coll, doc):
                        if self.duplicate_key_as_write_error:
                            write_errors.append(
                                {
                                    "index": idx,
                                    "code": 11000,
                                    "errmsg": "E11000 duplicate key error collection",
                                }
                            )
                            continue
                        msg = "E11000 duplicate key error collection"
                        raise IntegrityError(msg)
                    bucket.append(doc)
                    inserted += 1
                reply: dict[str, Any] = {"n": inserted, "ok": 1.0}
                if write_errors:
                    reply["writeErrors"] = write_errors
                return reply

            if "find" in cmd:
                coll = str(cmd["find"])
                filt = cmd.get("filter") or {}
                docs = [doc for doc in self.collections.get(coll, []) if _matches_filter(doc, filt)]
                if cmd.get("sort"):
                    docs = _sort_docs(docs, cmd["sort"])
                if cmd.get("limit") is not None:
                    docs = docs[: int(cmd["limit"])]
                projection = cmd.get("projection")
                batch = [_project_doc(doc, projection) for doc in docs]
                if self.find_batch_size is not None and len(batch) > self.find_batch_size:
                    cursor_id = self._next_cursor_id
                    self._next_cursor_id += 1
                    first_batch = batch[: self.find_batch_size]
                    self._cursors[cursor_id] = (coll, batch[self.find_batch_size :])
                    return {"cursor": {"firstBatch": first_batch, "id": cursor_id}, "ok": 1.0}
                return {"cursor": {"firstBatch": batch, "id": 0}, "ok": 1.0}

            if "aggregate" in cmd:
                coll = str(cmd["aggregate"])
                docs = list(self.collections.get(coll, []))
                for stage in cmd.get("pipeline") or ():
                    if "$match" in stage:
                        docs = [doc for doc in docs if _matches_filter(doc, stage["$match"])]
                    elif "$group" in stage:
                        spec = stage["$group"]
                        grouped: dict[Any, dict[str, Any]] = {}
                        for doc in docs:
                            group_key = _eval_expr(doc, spec["_id"])
                            acc = grouped.setdefault(group_key, {"_id": group_key})
                            for field_name, expr_spec in spec.items():
                                if field_name == "_id":
                                    continue
                                if isinstance(expr_spec, Mapping) and "$sum" in expr_spec:
                                    acc[field_name] = acc.get(field_name, 0) + int(_eval_expr(doc, expr_spec["$sum"]))
                        docs = list(grouped.values())
                return {"cursor": {"firstBatch": docs, "id": 0}, "ok": 1.0}

            if "getMore" in cmd:
                cursor_id = int(cmd["getMore"])
                _, remaining = self._cursors.pop(cursor_id, ("", []))
                if self.find_batch_size is not None and len(remaining) > self.find_batch_size:
                    next_batch = remaining[: self.find_batch_size]
                    self._cursors[cursor_id] = (str(cmd.get("collection") or ""), remaining[self.find_batch_size :])
                    return {"cursor": {"nextBatch": next_batch, "id": cursor_id}, "ok": 1.0}
                return {"cursor": {"nextBatch": remaining, "id": 0}, "ok": 1.0}

            if "findAndModify" in cmd:
                coll = str(cmd["findAndModify"])
                bucket = self.collections.setdefault(coll, [])
                filt = cmd.get("query") or {}
                matched = [doc for doc in bucket if _matches_filter(doc, filt)]
                if cmd.get("sort"):
                    matched = _sort_docs(matched, cmd["sort"])
                if not matched:
                    return {"value": None, "ok": 1.0}
                target = matched[0]
                if cmd.get("remove"):
                    bucket.remove(target)
                    return {"value": copy.deepcopy(target), "ok": 1.0}
                before = copy.deepcopy(target)
                _apply_update(target, cmd["update"])
                returned = copy.deepcopy(target) if cmd.get("new", False) else before
                return {"value": returned, "ok": 1.0}

            if "update" in cmd:
                coll = str(cmd["update"])
                bucket = self.collections.setdefault(coll, [])
                matched_count = 0
                modified_count = 0
                for spec in cmd["updates"]:
                    filt = spec.get("q") or {}
                    upd = spec["u"]
                    multi = bool(spec.get("multi", False))
                    for doc in bucket:
                        if _matches_filter(doc, filt):
                            matched_count += 1
                            if _apply_update(doc, upd):
                                modified_count += 1
                            if not multi:
                                break
                return {"n": matched_count, "nModified": modified_count, "ok": 1.0}

            if "delete" in cmd:
                coll = str(cmd["delete"])
                bucket = self.collections.setdefault(coll, [])
                deleted_count = 0
                for spec in cmd["deletes"]:
                    filt = spec.get("q") or {}
                    limit_val = int(spec.get("limit", 0))
                    kept_docs: list[dict[str, Any]] = []
                    removed_for_spec = 0
                    for doc in bucket:
                        if _matches_filter(doc, filt) and (limit_val == 0 or removed_for_spec < limit_val):
                            removed_for_spec += 1
                            deleted_count += 1
                        else:
                            kept_docs.append(doc)
                    bucket[:] = kept_docs
                self.collections[coll] = bucket
                return {"n": deleted_count, "ok": 1.0}

            if "killCursors" in cmd:
                killed: list[int] = []
                for cid in cmd.get("cursors", ()):
                    if int(cid) in self._cursors:
                        del self._cursors[int(cid)]
                        killed.append(int(cid))
                return {"cursorsKilled": killed, "ok": 1.0}

            msg = f"Unsupported MongoDB command in test harness: {cmd!r}"
            raise NotImplementedError(msg)


class _SyncHarnessClient:
    """Synchronous native client stand-in backed by _InMemoryMongoBackend."""

    def __init__(self, backend: _InMemoryMongoBackend) -> None:
        self._backend = backend

    @property
    def closed(self) -> bool:
        return self._backend.closed

    def run_command(self, command: Mapping[str, Any], *, database: str | None = None) -> dict[str, Any]:
        return self._backend.execute_command(command, database=database)

    def close(self) -> None:
        self._backend.closed = True


class _AsyncHarnessClient:
    """Asynchronous native client stand-in backed by _InMemoryMongoBackend."""

    def __init__(self, backend: _InMemoryMongoBackend) -> None:
        self._backend = backend

    @property
    def closed(self) -> bool:
        return self._backend.closed

    async def run_command(self, command: Mapping[str, Any], *, database: str | None = None) -> dict[str, Any]:
        return self._backend.execute_command(command, database=database)

    async def close(self) -> None:
        self._backend.closed = True


def _build_store(
    mode: Literal["sync", "async"],
    *,
    duplicate_key_as_write_error: bool = False,
    database: str | None = None,
) -> tuple[Any, Any, _InMemoryMongoBackend]:
    backend = _InMemoryMongoBackend(duplicate_key_as_write_error=duplicate_key_as_write_error)
    driver = _DRIVER_CLASSES[mode](MongoDBConfig(url="mongodb://localhost:27017", database="vertebra_test"))
    driver._client = _SyncHarnessClient(backend) if mode == "sync" else _AsyncHarnessClient(backend)
    store = _STORE_CLASSES[mode](driver, database=database)
    return store, driver, backend


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mongodb_queue_store_exports_schema_and_protocols(mode: Literal["sync", "async"]) -> None:
    """Verify lazy exports, protocol conformance, collection validation, and createIndexes setup."""
    pkg = importlib.import_module("vertebra.db.adapters.mongodb")
    assert pkg.SyncMongoDBQueueStore is DirectSyncMongoDBQueueStore
    assert pkg.AsyncMongoDBQueueStore is DirectAsyncMongoDBQueueStore

    store, driver, backend = _build_store(mode, database="queue_db")
    assert isinstance(store, _STORE_PROTOCOLS[mode])
    assert isinstance(store, _RELEASE_PROTOCOLS[mode])
    assert isinstance(store, _CANCEL_PROTOCOLS[mode])
    assert store.collection_name == "vertebra_queue_jobs"
    assert store.lease_collection_name == "vertebra_queue_leases"
    assert store.unique_keys_collection_name == "vertebra_queue_unique_keys"
    assert store.database == "queue_db"

    with pytest.raises(ValueError, match="collection_name"):
        _STORE_CLASSES[mode](driver, collection_name="invalid name")

    await settle(mode, store.ensure_schema())
    await settle(mode, store.ensure_schema())

    job_index_keys = [tuple(idx["key"].items()) for idx in backend.indexes["vertebra_queue_jobs"]]
    assert (("queue", 1), ("status", 1), ("scheduled_at_ms", 1), ("lease_until_ms", 1)) in job_index_keys
    assert backend.indexes["vertebra_queue_unique_keys"][0]["key"] == {"unique_key": 1}
    assert backend.indexes["vertebra_queue_unique_keys"][0]["unique"] is True
    assert backend.indexes["vertebra_queue_leases"][0]["key"] == {"lease_key": 1}
    assert backend.indexes["vertebra_queue_leases"][0]["unique"] is True
    assert all(db == "queue_db" for db, _ in backend.commands)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mongodb_queue_store_claim_ordering_fencing_ack_and_metadata(
    mode: Literal["sync", "async"],
) -> None:
    """Verify atomic findAndModify priority ordering, early stop on None, attempt/worker fencing, and metadata."""
    store, _, backend = _build_store(mode)
    await settle(mode, store.ensure_schema())

    now_ms = int(time.time() * 1000)
    await settle(
        mode,
        store.enqueue_many(
            [
                QueueEntry(
                    job_id="low-1",
                    queue="io",
                    task_name="tasks.low",
                    payload=b'{"n":1}',
                    priority=1,
                    headers={"trace": "t1"},
                    metadata={"tenant": "acme", "flags": [1, 2]},
                ),
                QueueEntry(
                    job_id="high-1",
                    queue="io",
                    task_name="tasks.high",
                    payload=b'{"n":2}',
                    priority=10,
                    metadata={"tenant": "globex", "nested": {"ok": True}},
                ),
                QueueEntry(
                    job_id="future-1",
                    queue="io",
                    task_name="tasks.future",
                    payload=b"{}",
                    priority=99,
                    scheduled_at_ms=now_ms + 60_000,
                ),
                QueueEntry(
                    job_id="expired-1",
                    queue="io",
                    task_name="tasks.expired",
                    payload=b"{}",
                    priority=99,
                    expires_at_ms=now_ms - 1000,
                ),
            ]
        ),
    )

    with pytest.raises(ValueError, match="limit"):
        await settle(mode, store.claim(["io"], limit=0, worker_id="w-1"))
    assert await settle(mode, store.claim([], limit=2, worker_id="w-1")) == []

    backend.commands.clear()
    claimed = await settle(mode, store.claim(["io"], limit=5, worker_id="w-1", lease_seconds=30.0))
    assert [entry.job_id for entry in claimed] == ["high-1", "low-1"]
    assert claimed[0].metadata == {"tenant": "globex", "nested": {"ok": True}}
    assert claimed[1].metadata == {"tenant": "acme", "flags": [1, 2]}
    assert claimed[1].headers == {"trace": "t1"}

    find_and_modify_calls = [cmd for _, cmd in backend.commands if "findAndModify" in cmd]
    assert len(find_and_modify_calls) == 3
    assert find_and_modify_calls[0]["sort"] == {"priority": -1, "created_at_ms": 1}
    assert find_and_modify_calls[0]["new"] is True

    assert await settle(mode, store.ack("high-1", attempt=2, worker_id="w-1")) is False
    assert await settle(mode, store.ack("high-1", attempt=1, worker_id="w-other")) is False
    assert await settle(mode, store.ack("high-1", attempt=1, worker_id="w-1")) is True
    assert await settle(mode, store.ack("high-1", attempt=1, worker_id="w-1")) is False

    completed = await settle(mode, store.get_entry("high-1"))
    assert completed is not None
    assert completed.worker_id is None
    assert completed.completed_at_ms is not None
    assert await settle(mode, store.get_entry_status("high-1")) == "completed"


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mongodb_queue_store_nack_retry_expired_claim_release_and_dlq(
    mode: Literal["sync", "async"],
) -> None:
    """Verify nack retry/DLQ transitions, expired lease reclaim on claim/claim_job, release, and pop_dead_letter."""
    store, _, backend = _build_store(mode)
    await settle(mode, store.ensure_schema())

    await settle(
        mode,
        store.enqueue(
            QueueEntry(
                job_id="retry-1",
                queue="default",
                task_name="tasks.work",
                payload=b"payload",
                max_attempts=2,
            )
        ),
    )

    claimed = await settle(mode, store.claim_job("retry-1", worker_id="w-1", lease_seconds=30.0, expected_attempt=1))
    assert claimed is not None
    assert claimed.attempt == 1

    assert await settle(mode, store.nack("retry-1", attempt=99, error="bad", retry_delay_s=0.0)) is False
    assert (
        await settle(mode, store.nack("retry-1", attempt=1, error="boom-1", retry_delay_s=0.0, worker_id="wrong"))
        is False
    )
    assert (
        await settle(mode, store.nack("retry-1", attempt=1, error="boom-1", retry_delay_s=0.0, worker_id="w-1")) is True
    )

    reclaimed = await settle(mode, store.claim(["default"], limit=1, worker_id="w-2", lease_seconds=30.0))
    assert len(reclaimed) == 1
    assert reclaimed[0].attempt == 2
    assert reclaimed[0].error == "boom-1"

    assert await settle(mode, store.release("retry-1", attempt=2, worker_id="wrong")) is False
    assert await settle(mode, store.release("retry-1", attempt=2, worker_id="w-2", delay_seconds=0.0)) is True

    reclaimed_again = await settle(mode, store.claim(["default"], limit=1, worker_id="w-3", lease_seconds=0.0))
    assert len(reclaimed_again) == 1
    assert reclaimed_again[0].attempt == 2

    assert (
        await settle(mode, store.nack("retry-1", attempt=2, error="boom-final", retry_delay_s=1.0, worker_id="w-3"))
        is True
    )
    assert await settle(mode, store.get_entry_status("retry-1")) == "dead_letter"

    popped = await settle(mode, store.pop_dead_letter("retry-1"))
    assert popped is not None
    assert popped.job_id == "retry-1"
    assert popped.error == "boom-final"
    assert await settle(mode, store.pop_dead_letter("retry-1")) is None

    await settle(
        mode,
        store.enqueue(
            QueueEntry(
                job_id="exp-claim",
                queue="default",
                task_name="tasks.exp",
                payload=b"p",
                max_attempts=3,
            )
        ),
    )
    first_claim = await settle(mode, store.claim(["default"], limit=1, worker_id="w-a", lease_seconds=30.0))
    assert len(first_claim) == 1
    backend.collections["vertebra_queue_jobs"][0]["lease_until_ms"] = int(time.time() * 1000) - 500
    backend.collections["vertebra_queue_jobs"][0]["cancel_requested"] = True

    second_claim = await settle(mode, store.claim(["default"], limit=1, worker_id="w-b", lease_seconds=30.0))
    assert len(second_claim) == 1
    assert second_claim[0].attempt == 2
    assert second_claim[0].worker_id == "w-b"
    assert backend.collections["vertebra_queue_jobs"][0]["cancel_requested"] is False


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mongodb_queue_store_request_cancel_renew_claims_and_maintenance(
    mode: Literal["sync", "async"],
) -> None:
    """Verify request_cancel, renew_claims, heartbeat, reap_stale, promote_scheduled, and cleanup_terminal."""
    store, _, backend = _build_store(mode)
    await settle(mode, store.ensure_schema())

    now_ms = int(time.time() * 1000)
    await settle(
        mode,
        store.enqueue_many(
            [
                QueueEntry(job_id="j1", queue="q", task_name="t", payload=b"1"),
                QueueEntry(job_id="j2", queue="q", task_name="t", payload=b"2"),
                QueueEntry(
                    job_id="j-sched",
                    queue="q",
                    task_name="t",
                    payload=b"3",
                    scheduled_at_ms=now_ms - 50,
                ),
            ]
        ),
    )

    assert await settle(mode, store.promote_scheduled(limit=10, now_ms=now_ms)) == 1
    claimed = await settle(mode, store.claim(["q"], limit=2, worker_id="w-1", lease_seconds=30.0))
    assert [entry.job_id for entry in claimed] == ["j1", "j2"]

    assert await settle(mode, store.request_cancel("j1")) is True
    assert await settle(mode, store.request_cancel("missing")) is False

    empty_renewal = await settle(mode, store.renew_claims([], worker_id="w-1", lease_seconds=30.0))
    assert empty_renewal == QueueHeartbeatResult()

    renewal = await settle(mode, store.renew_claims(["j1", "j2", "j-missing"], worker_id="w-1", lease_seconds=30.0))
    assert renewal == QueueHeartbeatResult(
        touched_job_ids=frozenset({"j1", "j2"}),
        missed_job_ids=frozenset({"j-missing"}),
        cancel_requested_job_ids=frozenset({"j1"}),
    )

    assert await settle(mode, store.heartbeat(["j1"], worker_id="w-1", lease_seconds=60.0)) == 1
    assert await settle(mode, store.touch_heartbeats(["j1"], heartbeat_at_ms=now_ms + 10)) == 1
    assert await settle(mode, store.null_heartbeats(["j1"])) == 1
    assert await settle(mode, store.assign_worker("j2", worker_id="w-2", attempt=1)) is True
    assert await settle(mode, store.cancel("j-sched")) is True
    assert await settle(mode, store.get_entry_status("j-sched")) == "cancelled"

    backend.collections["vertebra_queue_jobs"][0]["lease_until_ms"] = now_ms - 1000
    assert await settle(mode, store.reap_stale()) == 1
    reaped = await settle(mode, store.get_entry("j1"))
    assert reaped is not None
    assert reaped.attempt == 2
    assert reaped.worker_id is None

    assert await settle(mode, store.cleanup_terminal(before_ms=now_ms + 100_000)) == 1
    assert await settle(mode, store.get_entry("j-sched")) is None


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("dup_as_write_error", [False, True], ids=["integrity_exc", "write_errors"])
async def test_mongodb_queue_store_leases_and_reserve_identity(
    mode: Literal["sync", "async"],
    dup_as_write_error: bool,
) -> None:
    """Verify acquire_lease, release_lease, reserve_identity duplicate-key conflict handling, and key lookup."""
    store, driver, backend = _build_store(mode, duplicate_key_as_write_error=dup_as_write_error)
    await settle(mode, store.ensure_schema())

    assert await settle(mode, store.acquire_lease("cron:hourly", owner_id="node-a", ttl_seconds=30.0)) is True
    assert await settle(mode, store.acquire_lease("cron:hourly", owner_id="node-b", ttl_seconds=30.0)) is False
    assert await settle(mode, store.acquire_lease("cron:hourly", owner_id="node-a", ttl_seconds=30.0)) is True

    backend.collections["vertebra_queue_leases"][0]["expires_at_ms"] = int(time.time() * 1000) - 100
    assert await settle(mode, store.acquire_lease("cron:hourly", owner_id="node-b", ttl_seconds=30.0)) is True
    assert await settle(mode, store.release_lease("cron:hourly", owner_id="node-a")) is False
    assert await settle(mode, store.release_lease("cron:hourly", owner_id="node-b")) is True

    assert (
        await settle(
            mode,
            store.reserve_identity("order:42", job_id="job-42", task_name="orders.process", ttl_seconds=60.0),
        )
        is None
    )
    conflict = await settle(
        mode,
        store.reserve_identity("order:42", job_id="job-99", task_name="orders.process", ttl_seconds=60.0),
    )
    assert isinstance(conflict, QueueReservation)
    assert conflict.key == "order:42"
    assert conflict.job_id == "job-42"

    backend.collections["vertebra_queue_unique_keys"][0]["expires_at_ms"] = int(time.time() * 1000) - 50
    replaced = await settle(
        mode,
        store.reserve_identity("order:42", job_id="job-99", task_name="orders.process", ttl_seconds=60.0),
    )
    assert replaced is None
    active = await settle(mode, store.get_reservation("order:42"))
    assert active is not None
    assert active.job_id == "job-99"

    await settle(
        mode,
        store.enqueue(
            QueueEntry(
                job_id="job-99",
                queue="orders",
                task_name="orders.process",
                payload=b"{}",
                headers={"idempotency_key": "hdr-key-1"},
            )
        ),
    )
    by_reserved_key = await settle(mode, store.get_entry_by_key("order:42", queue="orders"))
    assert by_reserved_key is not None
    assert by_reserved_key.job_id == "job-99"
    by_header_key = await settle(mode, store.get_entry_by_key("hdr-key-1", queue="orders"))
    assert by_header_key is not None
    assert by_header_key.job_id == "job-99"

    assert await settle(mode, store.reset_identity("order:42", expected_job_id="wrong-job")) is False
    assert await settle(mode, store.reset_identity("order:42", expected_job_id="job-99")) is True
    assert await settle(mode, store.get_reservation("order:42")) is None

    assert await settle(mode, store.reserve_unique_key("idem:1", ttl_seconds=30.0)) is True
    assert await settle(mode, store.reserve_unique_key("idem:1", ttl_seconds=30.0)) is False
    assert await settle(mode, store.release_unique_key("idem:1")) is True

    await settle(mode, store.close() if mode == "sync" else store.aclose())
    assert driver.closed is True


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("error_reply", "expected_exc"),
    [
        ({"ok": 0, "errmsg": "not primary"}, DatabaseError),
        ({"ok": 2, "errmsg": "unexpected status"}, DatabaseError),
        ({"ok": 1.0, "writeConcernError": {"code": 64, "errmsg": "write concern failed"}}, DatabaseError),
        ({"ok": 1.0, "writeErrors": [{"code": 42, "errmsg": "write failed"}]}, DatabaseError),
        ({"ok": 1.0, "writeErrors": [{"code": 11000, "errmsg": "E11000 duplicate key"}]}, IntegrityError),
    ],
    ids=["ok_0", "ok_2", "write_concern_error", "write_errors", "duplicate_write_error"],
)
async def test_mongodb_queue_store_raises_on_find_getmore_and_find_and_modify_errors(
    mode: Literal["sync", "async"],
    error_reply: dict[str, Any],
    expected_exc: type[BaseException],
) -> None:
    """Verify find, getMore, and findAndModify commands raise consistently on ok != 1, writeConcernError, and writeErrors."""
    store, driver, backend = _build_store(mode)
    try:
        await settle(mode, store.ensure_schema())
        await settle(
            mode,
            store.enqueue_many(
                [
                    QueueEntry(job_id="err-1", queue="q", task_name="t", payload=b"1"),
                    QueueEntry(job_id="err-2", queue="q", task_name="t", payload=b"2"),
                ]
            ),
        )

        backend.command_errors["find"] = [dict(error_reply)]
        with pytest.raises(expected_exc):
            await settle(mode, store.get_entry("err-1"))

        backend.find_batch_size = 1
        backend.command_errors["getMore"] = [dict(error_reply)]
        with pytest.raises(expected_exc):
            await settle(mode, store.list_entries("q", limit=10))
        backend.find_batch_size = None

        backend.command_errors["findAndModify"] = [dict(error_reply)]
        with pytest.raises(expected_exc):
            await settle(mode, store.claim(["q"], limit=1, worker_id="w-1"))

        backend.command_errors["findAndModify"] = [dict(error_reply)]
        with pytest.raises(expected_exc):
            await settle(mode, store.claim_job("err-1", worker_id="w-1"))

        backend.command_errors["findAndModify"] = [dict(error_reply)]
        with pytest.raises(expected_exc):
            await settle(mode, store.pop_dead_letter("err-1"))

        backend.command_errors["findAndModify"] = [dict(error_reply)]
        with pytest.raises(expected_exc):
            await settle(mode, store.acquire_lease("lease-err", owner_id="w-1", ttl_seconds=10.0))

        backend.duplicate_key_as_write_error = True
        assert await settle(mode, store.reserve_unique_key("uk-err", ttl_seconds=10.0)) is True
        backend.command_errors["findAndModify"] = [dict(error_reply)]
        with pytest.raises(expected_exc):
            await settle(mode, store.reserve_unique_key("uk-err", ttl_seconds=10.0))

        assert (
            await settle(
                mode,
                store.reserve_identity("id-err", job_id="err-1", task_name="t", ttl_seconds=10.0),
            )
            is None
        )
        backend.command_errors["findAndModify"] = [dict(error_reply)]
        with pytest.raises(expected_exc):
            await settle(
                mode,
                store.reserve_identity("id-err", job_id="err-2", task_name="t", ttl_seconds=10.0),
            )
    finally:
        await settle(mode, store.close() if mode == "sync" else store.aclose())
        assert driver.closed is True


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mongodb_queue_store_acquire_lease_single_attempt_paths(mode: Literal["sync", "async"]) -> None:
    """Verify acquire_lease issues a single findAndModify plus optional insert without dead loop retries."""
    store, _, backend = _build_store(mode, duplicate_key_as_write_error=True)
    try:
        await settle(mode, store.ensure_schema())
        backend.commands.clear()

        assert await settle(mode, store.acquire_lease("lease-single", owner_id="w-a", ttl_seconds=30.0)) is True
        assert [next(iter(cmd)) for _, cmd in backend.commands] == ["findAndModify", "insert"]

        backend.commands.clear()
        assert await settle(mode, store.acquire_lease("lease-single", owner_id="w-b", ttl_seconds=30.0)) is False
        assert [next(iter(cmd)) for _, cmd in backend.commands] == ["findAndModify", "insert"]

        backend.commands.clear()
        assert await settle(mode, store.acquire_lease("lease-single", owner_id="w-a", ttl_seconds=30.0)) is True
        assert [next(iter(cmd)) for _, cmd in backend.commands] == ["findAndModify"]
    finally:
        await settle(mode, store.close() if mode == "sync" else store.aclose())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mongodb_queue_store_unlimited_find_kill_cursors_unique_key_takeover_and_cancel_task(
    mode: Literal["sync", "async"],
) -> None:
    """Verify unlimited find omits singleBatch, killCursors fires on early exit, takeover clears stale fields, and cancel_task respects include_running."""
    store, _, backend = _build_store(mode, duplicate_key_as_write_error=True)
    try:
        await settle(mode, store.ensure_schema())
        now_ms = int(time.time() * 1000)
        await settle(
            mode,
            store.enqueue_many(
                [
                    QueueEntry(job_id="u1", queue="q", task_name="t", payload=b"1"),
                    QueueEntry(job_id="u2", queue="q", task_name="t", payload=b"2"),
                    QueueEntry(job_id="u3", queue="q", task_name="t", payload=b"3"),
                ]
            ),
        )
        claimed = await settle(mode, store.claim(["q"], limit=2, worker_id="w-1", lease_seconds=30.0))
        assert [e.job_id for e in claimed] == ["u1", "u2"]

        assert await settle(mode, store.cancel_task("u1", include_running=False)) is False
        assert await settle(mode, store.get_entry_status("u1")) == "claimed"
        assert (
            await settle(mode, store.cancel_claimed("u1", attempt=1, worker_id="other-worker", error="stale")) is False
        )
        assert await settle(mode, store.cancel_claimed("u1", attempt=2, worker_id="w-1", error="stale")) is False
        assert await settle(mode, store.get_entry_status("u1")) == "claimed"
        assert await settle(mode, store.cancel_task("u3", include_running=False)) is True
        assert await settle(mode, store.get_entry_status("u3")) == "cancelled"
        assert await settle(mode, store.cancel_claimed("u1", attempt=1, worker_id="w-1", error="cancelled")) is True
        assert await settle(mode, store.get_entry_status("u1")) == "cancelled"

        await settle(mode, store.enqueue(QueueEntry(job_id="u4", queue="q", task_name="t", payload=b"4")))
        claimed_more = await settle(mode, store.claim(["q"], limit=1, worker_id="w-1", lease_seconds=30.0))
        assert [e.job_id for e in claimed_more] == ["u4"]
        backend.find_batch_size = 1
        backend.commands.clear()
        renewal = await settle(mode, store.renew_claims(["u2", "u4"], worker_id="w-1", lease_seconds=30.0))
        assert renewal.touched_job_ids == frozenset({"u2", "u4"})
        find_cmds = [cmd for _, cmd in backend.commands if "find" in cmd]
        assert len(find_cmds) == 1
        assert "singleBatch" not in find_cmds[0]
        assert any("getMore" in cmd for _, cmd in backend.commands)
        assert await settle(mode, store.cancel_task("u4", include_running=True)) is True
        assert await settle(mode, store.get_entry_status("u4")) == "cancelled"

        backend.find_batch_size = 1
        backend.command_errors["getMore"] = [{"ok": 0, "errmsg": "cursor fail"}]
        backend.commands.clear()
        with pytest.raises(DatabaseError):
            await settle(mode, store.list_entries("q", limit=5))
        assert any("killCursors" in cmd for _, cmd in backend.commands)
        backend.find_batch_size = None

        assert (
            await settle(
                mode,
                store.reserve_identity("shared-k", job_id="old-job", task_name="old.task", ttl_seconds=1.0),
            )
            is None
        )
        backend.collections["vertebra_queue_unique_keys"][0]["expires_at_ms"] = now_ms - 100
        backend.collections["vertebra_queue_unique_keys"][0]["created_at_ms"] = 123
        assert await settle(mode, store.reserve_unique_key("shared-k", ttl_seconds=60.0)) is True
        stored_uk = backend.collections["vertebra_queue_unique_keys"][0]
        assert stored_uk["job_id"] is None
        assert stored_uk["task_name"] is None
        assert stored_uk["created_at_ms"] >= now_ms

        backend.collections["vertebra_queue_unique_keys"].clear()
        assert (
            await settle(
                mode,
                store.reserve_identity("race-k", job_id="owner-1", task_name="t.run", ttl_seconds=60.0),
            )
            is None
        )
        backend.command_errors["findAndModify"] = [{"value": None, "ok": 1.0}]
        backend.collections["vertebra_queue_unique_keys"].clear()
        with pytest.raises(RuntimeError, match="Failed to resolve identity reservation"):
            orig_insert = backend.execute_command

            def _always_dup(command: Mapping[str, Any], *, database: str | None = None) -> dict[str, Any]:
                if "insert" in command and command["insert"] == "vertebra_queue_unique_keys":
                    return {
                        "n": 0,
                        "ok": 1.0,
                        "writeErrors": [{"index": 0, "code": 11000, "errmsg": "E11000 duplicate key"}],
                    }
                return orig_insert(command, database=database)

            backend_any: Any = backend
            backend_any.execute_command = _always_dup
            try:
                await settle(
                    mode,
                    store.reserve_identity("race-k", job_id="owner-2", task_name="t.run", ttl_seconds=60.0),
                )
            finally:
                backend_any.execute_command = orig_insert
    finally:
        await settle(mode, store.close() if mode == "sync" else store.aclose())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mongodb_replace_payload_statistics_and_ready_only_expire(
    mode: Literal["sync", "async"],
) -> None:
    """Verify MongoDB replace_payload CAS, get_statistics aggregation, and ready-only expire_overdue."""
    store, _, backend = _build_store(mode)
    payload_proto = SyncQueuePayloadCapable if mode == "sync" else AsyncQueuePayloadCapable
    assert isinstance(cast("object", store), payload_proto)

    try:
        now_ms = int(time.time() * 1000)
        await settle(mode, store.enqueue(QueueEntry(job_id="m-ready", queue="q1", task_name="t", payload=b"v1")))
        await settle(
            mode,
            store.enqueue(
                QueueEntry(job_id="m-sched", queue="q1", task_name="t", payload=b"s1", scheduled_at_ms=now_ms + 60_000)
            ),
        )
        await settle(
            mode,
            store.enqueue(
                QueueEntry(job_id="m-exp", queue="q1", task_name="t", payload=b"e1", expires_at_ms=now_ms - 1000)
            ),
        )
        await settle(
            mode,
            store.enqueue(
                QueueEntry(job_id="m-claimed", queue="q2", task_name="t", payload=b"c1", expires_at_ms=now_ms - 1000)
            ),
        )
        await settle(mode, store.enqueue(QueueEntry(job_id="m-done", queue="q2", task_name="t", payload=b"d1")))

        claimed_q2 = await settle(mode, store.claim(["q2"], limit=2, worker_id="w-1", lease_seconds=30.0))
        assert [c.job_id for c in claimed_q2] == ["m-done"]
        assert await settle(mode, store.ack("m-done", attempt=1, worker_id="w-1")) is True
        claimed_doc = next(doc for doc in backend.collections["vertebra_queue_jobs"] if doc["job_id"] == "m-claimed")
        claimed_doc["status"] = "claimed"
        claimed_doc["worker_id"] = "w-1"

        assert await settle(mode, store.replace_payload("m-ready", attempt=1, expected=b"bad", payload=b"v2")) is False
        assert await settle(mode, store.replace_payload("m-ready", attempt=2, expected=b"v1", payload=b"v2")) is False
        assert await settle(mode, store.replace_payload("m-done", attempt=1, expected=b"d1", payload=b"d2")) is False
        assert await settle(mode, store.replace_payload("m-ready", attempt=1, expected=b"v1", payload=b"v2")) is True
        assert (await settle(mode, store.get_entry("m-ready"))).payload == b"v2"
        assert await settle(mode, store.replace_payload("m-claimed", attempt=1, expected=b"c1", payload=b"c2")) is True
        assert (await settle(mode, store.get_entry("m-claimed"))).payload == b"c2"

        assert await settle(mode, store.expire_overdue(now_ms=now_ms)) == 1
        assert await settle(mode, store.get_entry_status("m-exp")) == "expired"
        assert await settle(mode, store.get_entry_status("m-claimed")) == "claimed"

        assert await settle(mode, store.get_statistics()) == {
            "ready": 1,
            "scheduled": 1,
            "claimed": 1,
            "completed": 1,
            "dead_letter": 0,
            "cancelled": 0,
            "expired": 1,
            "dlq": 0,
            "total": 5,
        }
        assert await settle(mode, store.get_statistics("q1")) == {
            "ready": 1,
            "scheduled": 1,
            "claimed": 0,
            "completed": 0,
            "dead_letter": 0,
            "cancelled": 0,
            "expired": 1,
            "dlq": 0,
            "total": 3,
        }
    finally:
        await settle(mode, store.close() if mode == "sync" else store.aclose())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mongodb_queue_reap_stale_batches_updates_and_nack_projects_lightweight_fields(
    mode: Literal["sync", "async"],
) -> None:
    """Verify reap_stale batches stale docs into chunked update commands and nack omits payload and result."""
    store, _, backend = _build_store(mode)
    try:
        await settle(mode, store.ensure_schema())
        now_ms = int(time.time() * 1000)
        await settle(
            mode,
            store.enqueue_many(
                [
                    QueueEntry(job_id=f"stale-{idx}", queue="q", task_name="t", payload=b"big-payload")
                    for idx in range(5)
                ]
            ),
        )
        claimed = await settle(mode, store.claim(["q"], limit=5, worker_id="w-1", lease_seconds=30.0))
        assert len(claimed) == 5

        backend.commands.clear()
        assert (
            await settle(mode, store.nack("stale-0", attempt=1, error="err", retry_delay_s=0.0, worker_id="w-1"))
            is True
        )
        nack_find_cmds = [cmd for _, cmd in backend.commands if "find" in cmd]
        assert len(nack_find_cmds) == 1
        projection = nack_find_cmds[0].get("projection")
        assert projection is not None
        assert "payload" not in projection
        assert "result" not in projection

        for doc in backend.collections["vertebra_queue_jobs"]:
            if doc["status"] == "claimed":
                doc["lease_until_ms"] = now_ms - 500
        backend.commands.clear()
        assert await settle(mode, store.reap_stale()) == 4
        update_cmds = [cmd for _, cmd in backend.commands if "update" in cmd]
        assert len(update_cmds) == 1
        assert len(update_cmds[0]["updates"]) == 4
    finally:
        await settle(mode, store.close() if mode == "sync" else store.aclose())
