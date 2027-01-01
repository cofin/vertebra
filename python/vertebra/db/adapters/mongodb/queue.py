"""MongoDB-backed synchronous and asynchronous durable queue stores using findOneAndUpdate."""

import contextlib
import time
import uuid
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Literal

from vertebra._vertebra import DatabaseError, IntegrityError
from vertebra.db.driver.capabilities import (
    AsyncNotificationSource,
    AsyncQueueCancelRequestCapable,
    AsyncQueuePayloadCapable,
    AsyncQueueReleaseCapable,
    AsyncQueueStore,
    QueueEntry,
    QueueHeartbeatResult,
    QueueReservation,
    SyncNotificationSource,
    SyncQueueCancelRequestCapable,
    SyncQueuePayloadCapable,
    SyncQueueReleaseCapable,
    SyncQueueStore,
)
from vertebra.db.driver.sql_queue import (
    build_queue_statistics,
    build_renewal_result,
    compute_next_due_delay,
    normalize_job_ids,
    row_to_queue_entry,
    row_to_reservation,
    validate_positive_limit,
)

if TYPE_CHECKING:
    from vertebra.db.adapters.mongodb.driver import AsyncMongoDBDriver, SyncMongoDBDriver

__all__ = (
    "AsyncMongoDBQueueStore",
    "SyncMongoDBQueueStore",
)

_DUPLICATE_KEY_CODES = frozenset({11000, 11001, 12582})
_TERMINAL_STATUSES = ("completed", "cancelled", "dead_letter", "expired")
_IDENTITY_MAX_RETRIES = 16
_REAP_BATCH_SIZE: Final[int] = 500
_NACK_PROJECTION: Final[dict[str, int]] = {
    "job_id": 1,
    "attempt": 1,
    "max_attempts": 1,
    "worker_id": 1,
}


class _BaseMongoDBQueueStore:
    """Shared document mapping and MongoDB command builders for sync and async queue stores."""

    __slots__ = (
        "_collection_name",
        "_database",
        "_driver",
        "_lease_collection_name",
        "_notification_source",
        "_unique_keys_collection_name",
    )

    _driver: Any
    _database: str | None
    _notification_source: Any
    _collection_name: str
    _lease_collection_name: str
    _unique_keys_collection_name: str

    @property
    def collection_name(self) -> str:
        """Return the resolved jobs collection name."""
        return self._collection_name

    @property
    def lease_collection_name(self) -> str:
        """Return the resolved leases collection name."""
        return self._lease_collection_name

    @property
    def unique_keys_collection_name(self) -> str:
        """Return the resolved unique-keys collection name."""
        return self._unique_keys_collection_name

    @property
    def database(self) -> str | None:
        """Return the optional target database override."""
        return self._database

    def _init_mongo_store(
        self,
        driver: Any,
        collection_name: str,
        *,
        database: str | None = None,
        notification_source: Any = None,
        lease_collection_name: str | None = None,
        unique_keys_collection_name: str | None = None,
    ) -> None:
        self._driver = driver
        self._database = database
        self._notification_source = notification_source
        self._collection_name = _validate_collection_name(collection_name, "collection_name")
        self._lease_collection_name = _validate_collection_name(
            lease_collection_name if lease_collection_name is not None else "vertebra_queue_leases",
            "lease_collection_name",
        )
        self._unique_keys_collection_name = _validate_collection_name(
            unique_keys_collection_name if unique_keys_collection_name is not None else "vertebra_queue_unique_keys",
            "unique_keys_collection_name",
        )

    @staticmethod
    def _now_ms() -> int:
        return int(time.time() * 1000)

    def _index_commands(self) -> list[dict[str, Any]]:
        return [
            {
                "createIndexes": self._collection_name,
                "indexes": [
                    {
                        "key": {"queue": 1, "status": 1, "scheduled_at_ms": 1, "lease_until_ms": 1},
                        "name": f"idx_{self._collection_name}_claim",
                    },
                    {
                        "key": {"status": 1, "lease_until_ms": 1},
                        "name": f"idx_{self._collection_name}_stale",
                    },
                    {
                        "key": {"status": 1, "expires_at_ms": 1},
                        "name": f"idx_{self._collection_name}_expires",
                    },
                    {
                        "key": {"status": 1, "completed_at_ms": 1},
                        "name": f"idx_{self._collection_name}_terminal",
                    },
                    {
                        "key": {"priority": -1, "created_at_ms": 1},
                        "name": f"idx_{self._collection_name}_order",
                    },
                    {
                        "key": {"job_id": 1},
                        "name": f"idx_{self._collection_name}_job_id",
                        "unique": True,
                    },
                ],
            },
            {
                "createIndexes": self._unique_keys_collection_name,
                "indexes": [
                    {
                        "key": {"unique_key": 1},
                        "name": f"idx_{self._unique_keys_collection_name}_unique_key",
                        "unique": True,
                    }
                ],
            },
            {
                "createIndexes": self._lease_collection_name,
                "indexes": [
                    {
                        "key": {"lease_key": 1},
                        "name": f"idx_{self._lease_collection_name}_lease_key",
                        "unique": True,
                    }
                ],
            },
        ]

    @staticmethod
    def _entry_to_doc(entry: QueueEntry, job_id: str, now_ms: int) -> dict[str, Any]:
        return {
            "_id": job_id,
            "job_id": job_id,
            "queue": entry.queue,
            "task_name": entry.task_name,
            "payload": bytes(entry.payload),
            "attempt": entry.attempt,
            "max_attempts": entry.max_attempts,
            "status": "ready",
            "scheduled_at_ms": entry.scheduled_at_ms,
            "lease_until_ms": entry.lease_until_ms,
            "worker_id": entry.worker_id,
            "heartbeat_at_ms": entry.heartbeat_at_ms,
            "headers": dict(entry.headers),
            "metadata": dict(entry.metadata),
            "cancel_requested": False,
            "priority": entry.priority,
            "expires_at_ms": entry.expires_at_ms,
            "completed_at_ms": entry.completed_at_ms,
            "result": bytes(entry.result) if entry.result is not None else None,
            "error": entry.error,
            "last_error": entry.error,
            "created_at_ms": now_ms,
            "updated_at_ms": now_ms,
        }

    @staticmethod
    def _doc_to_entry(doc: Mapping[str, Any]) -> QueueEntry:
        return row_to_queue_entry(doc)

    def _insert_jobs_cmd(self, docs: Sequence[dict[str, Any]]) -> dict[str, Any]:
        return {"insert": self._collection_name, "documents": list(docs)}

    def _claim_find_and_modify_cmd(
        self,
        queues: Sequence[str],
        *,
        worker_id: str,
        lease_until_ms: int,
        now_ms: int,
    ) -> dict[str, Any]:
        query: dict[str, Any] = {
            "queue": {"$in": list(queues)},
            "$and": [
                {
                    "$or": [
                        {
                            "status": "ready",
                            "$or": [{"scheduled_at_ms": None}, {"scheduled_at_ms": {"$lte": now_ms}}],
                        },
                        {
                            "status": "claimed",
                            "lease_until_ms": {"$lte": now_ms},
                            "$expr": {"$lt": ["$attempt", "$max_attempts"]},
                        },
                    ]
                },
                {"$or": [{"expires_at_ms": None}, {"expires_at_ms": {"$gt": now_ms}}]},
            ],
        }
        return {
            "findAndModify": self._collection_name,
            "query": query,
            "sort": {"priority": -1, "created_at_ms": 1},
            "update": [
                {
                    "$set": {
                        "attempt": {
                            "$cond": {
                                "if": {"$eq": ["$status", "claimed"]},
                                "then": {"$add": ["$attempt", 1]},
                                "else": "$attempt",
                            }
                        },
                        "status": "claimed",
                        "worker_id": worker_id,
                        "lease_until_ms": lease_until_ms,
                        "cancel_requested": False,
                        "updated_at_ms": now_ms,
                    }
                }
            ],
            "new": True,
        }

    def _claim_job_find_and_modify_cmd(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_until_ms: int,
        now_ms: int,
        expected_attempt: int | None,
    ) -> dict[str, Any]:
        ready_branch: dict[str, Any] = {
            "status": "ready",
            "$or": [{"scheduled_at_ms": None}, {"scheduled_at_ms": {"$lte": now_ms}}],
        }
        if expected_attempt is not None:
            ready_branch["attempt"] = expected_attempt

        eligibility_branches: list[dict[str, Any]] = [ready_branch]
        if expected_attempt is None or expected_attempt > 1:
            expired_branch: dict[str, Any] = {
                "status": "claimed",
                "lease_until_ms": {"$lte": now_ms},
                "$expr": {"$lt": ["$attempt", "$max_attempts"]},
            }
            if expected_attempt is not None:
                expired_branch["attempt"] = expected_attempt - 1
            eligibility_branches.append(expired_branch)

        query: dict[str, Any] = {
            "job_id": job_id,
            "$and": [
                {"$or": eligibility_branches},
                {"$or": [{"expires_at_ms": None}, {"expires_at_ms": {"$gt": now_ms}}]},
            ],
        }
        return {
            "findAndModify": self._collection_name,
            "query": query,
            "update": [
                {
                    "$set": {
                        "attempt": {
                            "$cond": {
                                "if": {"$eq": ["$status", "claimed"]},
                                "then": {"$add": ["$attempt", 1]},
                                "else": "$attempt",
                            }
                        },
                        "status": "claimed",
                        "worker_id": worker_id,
                        "lease_until_ms": lease_until_ms,
                        "cancel_requested": False,
                        "updated_at_ms": now_ms,
                    }
                }
            ],
            "new": True,
        }

    def _ack_cmd(self, job_id: str, *, attempt: int, worker_id: str | None) -> dict[str, Any]:
        now_ms = self._now_ms()
        filt: dict[str, Any] = {"job_id": job_id, "attempt": attempt, "status": "claimed"}
        if worker_id is not None:
            filt["worker_id"] = worker_id
        return {
            "update": self._collection_name,
            "updates": [
                {
                    "q": filt,
                    "u": {
                        "$set": {
                            "status": "completed",
                            "completed_at_ms": now_ms,
                            "cancel_requested": False,
                            "lease_until_ms": 0,
                            "worker_id": None,
                            "updated_at_ms": now_ms,
                        }
                    },
                    "multi": False,
                }
            ],
        }

    def _nack_cmd(
        self,
        doc: Mapping[str, Any],
        *,
        error: str,
        retry_delay_s: float | None,
        worker_id: str | None,
    ) -> dict[str, Any]:
        now_ms = self._now_ms()
        attempt = int(doc["attempt"])
        max_attempts = int(doc["max_attempts"])
        filt: dict[str, Any] = {"job_id": str(doc["job_id"]), "attempt": attempt, "status": "claimed"}
        if worker_id is not None:
            filt["worker_id"] = worker_id
        if attempt >= max_attempts or retry_delay_s is None:
            update_doc: dict[str, Any] = {
                "$set": {
                    "status": "dead_letter",
                    "error": error,
                    "last_error": error,
                    "completed_at_ms": now_ms,
                    "cancel_requested": False,
                    "lease_until_ms": 0,
                    "worker_id": None,
                    "updated_at_ms": now_ms,
                }
            }
        else:
            update_doc = {
                "$set": {
                    "status": "ready",
                    "scheduled_at_ms": now_ms + int(retry_delay_s * 1000),
                    "error": error,
                    "last_error": error,
                    "cancel_requested": False,
                    "lease_until_ms": 0,
                    "worker_id": None,
                    "updated_at_ms": now_ms,
                },
                "$inc": {"attempt": 1},
            }
        return {
            "update": self._collection_name,
            "updates": [{"q": filt, "u": update_doc, "multi": False}],
        }

    def _release_cmd(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None,
        delay_seconds: float | None,
    ) -> dict[str, Any]:
        now_ms = self._now_ms()
        scheduled = now_ms + int(delay_seconds * 1000) if delay_seconds is not None and delay_seconds > 0 else None
        filt: dict[str, Any] = {"job_id": job_id, "attempt": attempt, "status": "claimed"}
        if worker_id is not None:
            filt["worker_id"] = worker_id
        return {
            "update": self._collection_name,
            "updates": [
                {
                    "q": filt,
                    "u": {
                        "$set": {
                            "status": "ready",
                            "scheduled_at_ms": scheduled,
                            "cancel_requested": False,
                            "lease_until_ms": 0,
                            "worker_id": None,
                            "updated_at_ms": now_ms,
                        }
                    },
                    "multi": False,
                }
            ],
        }

    def _heartbeat_cmd(self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> dict[str, Any]:
        now_ms = self._now_ms()
        return {
            "update": self._collection_name,
            "updates": [
                {
                    "q": {"job_id": {"$in": list(job_ids)}, "worker_id": worker_id, "status": "claimed"},
                    "u": {
                        "$set": {
                            "lease_until_ms": now_ms + int(lease_seconds * 1000),
                            "heartbeat_at_ms": now_ms,
                            "updated_at_ms": now_ms,
                        }
                    },
                    "multi": True,
                }
            ],
        }

    def _request_cancel_cmd(self, job_id: str) -> dict[str, Any]:
        return {
            "update": self._collection_name,
            "updates": [
                {
                    "q": {"job_id": job_id, "status": "claimed"},
                    "u": {"$set": {"cancel_requested": True, "updated_at_ms": self._now_ms()}},
                    "multi": False,
                }
            ],
        }

    def _prepare_enqueue_many(self, entries: Sequence[QueueEntry]) -> tuple[list[str], list[dict[str, Any]]]:
        now_ms = self._now_ms()
        jids: list[str] = []
        docs: list[dict[str, Any]] = []
        for entry in entries:
            jid = entry.job_id or uuid.uuid4().hex
            jids.append(jid)
            docs.append(self._entry_to_doc(entry, jid, now_ms))
        return jids, docs

    @staticmethod
    def _can_nack_doc(doc: Mapping[str, Any] | None, *, attempt: int, worker_id: str | None) -> bool:
        if doc is None or int(doc.get("attempt", 0)) != attempt:
            return False
        doc_worker = doc.get("worker_id")
        return not (worker_id is not None and doc_worker is not None and doc_worker != worker_id)

    @staticmethod
    def _renewal_result(job_ids: Sequence[str], docs: Sequence[Mapping[str, Any]]) -> QueueHeartbeatResult:
        return build_renewal_result(job_ids, docs, id_column="job_id")

    def _reap_stale_update_spec(self, doc: Mapping[str, Any], now_ms: int) -> dict[str, Any]:
        attempt = int(doc["attempt"])
        max_attempts = int(doc["max_attempts"])
        filt = {
            "job_id": doc["job_id"],
            "status": "claimed",
            "attempt": attempt,
            "lease_until_ms": {"$lte": now_ms},
        }
        if attempt >= max_attempts:
            last_error = doc.get("last_error") or "Visibility lease expired"
            error = doc.get("error") or doc.get("last_error") or "Visibility lease expired"
            update_doc: dict[str, Any] = {
                "$set": {
                    "status": "dead_letter",
                    "last_error": last_error,
                    "error": error,
                    "completed_at_ms": now_ms,
                    "worker_id": None,
                    "lease_until_ms": 0,
                    "cancel_requested": False,
                    "updated_at_ms": now_ms,
                }
            }
        else:
            update_doc = {
                "$set": {
                    "status": "ready",
                    "worker_id": None,
                    "lease_until_ms": 0,
                    "cancel_requested": False,
                    "updated_at_ms": now_ms,
                },
                "$inc": {"attempt": 1},
            }
        return {"q": filt, "u": update_doc, "multi": False}

    def _reap_stale_batch_cmd(self, docs: Sequence[Mapping[str, Any]], now_ms: int) -> dict[str, Any]:
        return {
            "update": self._collection_name,
            "updates": [self._reap_stale_update_spec(doc, now_ms) for doc in docs],
        }

    def _promote_scheduled_cmd(self, ids: Sequence[str], cutoff_ms: int) -> dict[str, Any]:
        return {
            "update": self._collection_name,
            "updates": [
                {
                    "q": {
                        "job_id": {"$in": list(ids)},
                        "status": "ready",
                        "scheduled_at_ms": {"$ne": None, "$lte": cutoff_ms},
                    },
                    "u": {"$set": {"scheduled_at_ms": None, "updated_at_ms": cutoff_ms}},
                    "multi": True,
                }
            ],
        }

    def _cancel_task_cmd(self, job_id: str, *, include_running: bool, error: str | None = None) -> dict[str, Any]:
        now_ms = self._now_ms()
        set_fields: dict[str, Any] = {
            "status": "cancelled",
            "lease_until_ms": 0,
            "worker_id": None,
            "cancel_requested": False,
            "completed_at_ms": now_ms,
            "updated_at_ms": now_ms,
        }
        if error is not None:
            set_fields["error"] = error
            set_fields["last_error"] = error
        status_filter: Any = {"$in": ["ready", "claimed"]} if include_running else "ready"
        return {
            "update": self._collection_name,
            "updates": [
                {
                    "q": {"job_id": job_id, "status": status_filter},
                    "u": {"$set": set_fields},
                    "multi": False,
                }
            ],
        }

    def _interrupt_task_cmd(self, job_id: str, *, error: str | None) -> dict[str, Any]:
        return self._cancel_task_cmd(job_id, include_running=True, error=error)

    def _cancel_claimed_cmd(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        error: str | None = None,
    ) -> dict[str, Any]:
        now_ms = self._now_ms()
        set_fields: dict[str, Any] = {
            "status": "cancelled",
            "lease_until_ms": 0,
            "worker_id": None,
            "cancel_requested": False,
            "completed_at_ms": now_ms,
            "updated_at_ms": now_ms,
        }
        if error is not None:
            set_fields["error"] = error
            set_fields["last_error"] = error
        filt: dict[str, Any] = {"job_id": job_id, "status": "claimed", "attempt": attempt}
        if worker_id is not None:
            filt["worker_id"] = worker_id
        return {
            "update": self._collection_name,
            "updates": [{"q": filt, "u": {"$set": set_fields}, "multi": False}],
        }

    @staticmethod
    def _list_entries_filter(queue: str | None, status: str | None) -> dict[str, Any]:
        filt: dict[str, Any] = {}
        if queue is not None:
            filt["queue"] = queue
        if status is not None:
            filt["status"] = status
        return filt

    @staticmethod
    def _cleanup_terminal_filter(before_ms: int) -> dict[str, Any]:
        return {
            "status": {"$in": list(_TERMINAL_STATUSES)},
            "$or": [
                {"completed_at_ms": {"$ne": None, "$lt": before_ms}},
                {"completed_at_ms": None, "updated_at_ms": {"$lt": before_ms}},
            ],
        }

    def _delete_terminal_cmd(self, filt: Mapping[str, Any]) -> dict[str, Any]:
        return {"delete": self._collection_name, "deletes": [{"q": dict(filt), "limit": 0}]}

    def _delete_terminal_ids_cmd(self, ids: Sequence[str]) -> dict[str, Any]:
        return {
            "delete": self._collection_name,
            "deletes": [
                {
                    "q": {"job_id": {"$in": list(ids)}, "status": {"$in": list(_TERMINAL_STATUSES)}},
                    "limit": 0,
                }
            ],
        }

    def _delete_expired_unique_keys_cmd(self, before_ms: int) -> dict[str, Any]:
        return {
            "delete": self._unique_keys_collection_name,
            "deletes": [{"q": {"expires_at_ms": {"$ne": None, "$lte": before_ms}}, "limit": 0}],
        }

    @staticmethod
    def _entry_by_key_header_filter(key: str, queue: str | None) -> dict[str, Any]:
        header_filt: dict[str, Any] = {
            "$or": [
                {"headers.key": key},
                {"headers.idempotency_key": key},
            ]
        }
        if queue is not None:
            header_filt["queue"] = queue
        return header_filt

    def _insert_unique_key_cmd(self, doc: Mapping[str, Any]) -> dict[str, Any]:
        return {"insert": self._unique_keys_collection_name, "documents": [dict(doc)]}

    @staticmethod
    def _identity_doc(
        key: str,
        *,
        job_id: str | None,
        task_name: str | None,
        expires_at_ms: int | None,
        now_ms: int,
    ) -> dict[str, Any]:
        return {
            "_id": key,
            "unique_key": key,
            "job_id": job_id,
            "task_name": task_name,
            "expires_at_ms": expires_at_ms,
            "created_at_ms": now_ms,
        }

    def _takeover_unique_key_cmd(
        self,
        key: str,
        *,
        job_id: str | None,
        task_name: str | None,
        expires_at_ms: int | None,
        now_ms: int,
    ) -> dict[str, Any]:
        return {
            "findAndModify": self._unique_keys_collection_name,
            "query": {
                "unique_key": key,
                "expires_at_ms": {"$ne": None, "$lte": now_ms},
            },
            "update": {
                "$set": {
                    "job_id": job_id,
                    "task_name": task_name,
                    "expires_at_ms": expires_at_ms,
                    "created_at_ms": now_ms,
                }
            },
            "new": True,
        }

    @staticmethod
    def _active_reservation_filter(key: str, now_ms: int) -> dict[str, Any]:
        return {
            "unique_key": key,
            "$or": [{"expires_at_ms": None}, {"expires_at_ms": {"$gt": now_ms}}],
        }

    def _reset_identity_cmd(self, key: str, *, expected_job_id: str | None) -> dict[str, Any]:
        filt: dict[str, Any] = {"unique_key": key}
        if expected_job_id is not None:
            filt["job_id"] = expected_job_id
        return {"delete": self._unique_keys_collection_name, "deletes": [{"q": filt, "limit": 1}]}

    def _assign_worker_cmd(self, job_id: str, *, worker_id: str, attempt: int) -> dict[str, Any]:
        return {
            "update": self._collection_name,
            "updates": [
                {
                    "q": {"job_id": job_id, "attempt": attempt, "status": "claimed"},
                    "u": {"$set": {"worker_id": worker_id, "updated_at_ms": self._now_ms()}},
                    "multi": False,
                }
            ],
        }

    def _touch_heartbeats_cmd(self, ids: Sequence[str], *, heartbeat_at_ms: int) -> dict[str, Any]:
        return {
            "update": self._collection_name,
            "updates": [
                {
                    "q": {"status": "claimed", "job_id": {"$in": list(ids)}},
                    "u": {"$set": {"heartbeat_at_ms": heartbeat_at_ms, "updated_at_ms": self._now_ms()}},
                    "multi": True,
                }
            ],
        }

    def _null_heartbeats_cmd(self, ids: Sequence[str]) -> dict[str, Any]:
        return {
            "update": self._collection_name,
            "updates": [
                {
                    "q": {"job_id": {"$in": list(ids)}},
                    "u": {"$set": {"heartbeat_at_ms": None, "updated_at_ms": self._now_ms()}},
                    "multi": True,
                }
            ],
        }

    def _replace_payload_cmd(
        self,
        job_id: str,
        *,
        attempt: int,
        expected: bytes,
        payload: bytes,
        status_scope: Literal["unfinished", "unclaimed", "claimed"] = "unfinished",
    ) -> dict[str, Any]:
        status_filter: Any = (
            "ready"
            if status_scope == "unclaimed"
            else ("claimed" if status_scope == "claimed" else {"$in": ["ready", "claimed"]})
        )
        return {
            "update": self._collection_name,
            "updates": [
                {
                    "q": {
                        "job_id": job_id,
                        "attempt": attempt,
                        "payload": bytes(expected),
                        "status": status_filter,
                    },
                    "u": {"$set": {"payload": bytes(payload), "updated_at_ms": self._now_ms()}},
                    "multi": False,
                }
            ],
        }

    def _statistics_cmd(self, queue: str | None, now_ms: int) -> dict[str, Any]:
        pipeline: list[dict[str, Any]] = []
        if queue is not None:
            pipeline.append({"$match": {"queue": queue}})
        pipeline.append(
            {
                "$group": {
                    "_id": "$status",
                    "cnt": {"$sum": 1},
                    "scheduled_cnt": {
                        "$sum": {
                            "$cond": [
                                {
                                    "$and": [
                                        {"$eq": ["$status", "ready"]},
                                        {"$ne": ["$scheduled_at_ms", None]},
                                        {"$gt": ["$scheduled_at_ms", now_ms]},
                                    ]
                                },
                                1,
                                0,
                            ]
                        }
                    },
                }
            }
        )
        return {
            "aggregate": self._collection_name,
            "pipeline": pipeline,
            "cursor": {},
        }

    @staticmethod
    def _parse_statistics_docs(docs: Sequence[Mapping[str, Any]]) -> dict[str, int]:
        rows = [
            {
                "status": str(doc["_id"]),
                "cnt": int(doc.get("cnt") or 0),
                "scheduled_cnt": int(doc.get("scheduled_cnt") or 0),
            }
            for doc in docs
            if doc.get("_id") is not None
        ]
        return build_queue_statistics(rows)

    @staticmethod
    def _expire_overdue_filter(now_ms: int) -> dict[str, Any]:
        return {
            "status": "ready",
            "expires_at_ms": {"$ne": None, "$lte": now_ms},
        }

    def _expire_overdue_cmd(self, filt: Mapping[str, Any], now_ms: int) -> dict[str, Any]:
        return {
            "update": self._collection_name,
            "updates": [
                {
                    "q": dict(filt),
                    "u": {
                        "$set": {
                            "status": "expired",
                            "lease_until_ms": 0,
                            "worker_id": None,
                            "cancel_requested": False,
                            "completed_at_ms": now_ms,
                            "updated_at_ms": now_ms,
                        }
                    },
                    "multi": True,
                }
            ],
        }

    @staticmethod
    def _next_due_delay_filter(queues: Sequence[str], now_ms: int) -> dict[str, Any]:
        return {
            "queue": {"$in": list(queues)},
            "status": "ready",
            "scheduled_at_ms": {"$gt": now_ms},
        }

    def _acquire_lease_find_and_modify_cmd(
        self,
        lease_key: str,
        *,
        owner_id: str,
        expires_at_ms: int,
        now_ms: int,
    ) -> dict[str, Any]:
        return {
            "findAndModify": self._lease_collection_name,
            "query": {
                "lease_key": lease_key,
                "$or": [
                    {"expires_at_ms": {"$lte": now_ms}},
                    {"owner_id": owner_id},
                ],
            },
            "update": {
                "$set": {
                    "owner_id": owner_id,
                    "expires_at_ms": expires_at_ms,
                }
            },
            "new": True,
        }

    def _insert_lease_cmd(self, lease_key: str, *, owner_id: str, expires_at_ms: int) -> dict[str, Any]:
        doc = {
            "_id": lease_key,
            "lease_key": lease_key,
            "owner_id": owner_id,
            "expires_at_ms": expires_at_ms,
        }
        return {"insert": self._lease_collection_name, "documents": [doc]}

    def _release_lease_cmd(self, lease_key: str, *, owner_id: str) -> dict[str, Any]:
        return {
            "delete": self._lease_collection_name,
            "deletes": [{"q": {"lease_key": lease_key, "owner_id": owner_id}, "limit": 1}],
        }

    @staticmethod
    def _find_cmd(
        collection: str,
        *,
        filter: Mapping[str, Any] | None = None,
        projection: Mapping[str, Any] | None = None,
        sort: Mapping[str, Any] | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        cmd: dict[str, Any] = {
            "find": collection,
            "filter": dict(filter) if filter is not None else {},
        }
        if projection is not None:
            cmd["projection"] = dict(projection)
        if sort is not None:
            cmd["sort"] = dict(sort)
        if limit is not None:
            cmd["limit"] = limit
            cmd["batchSize"] = limit
            cmd["singleBatch"] = True
        return cmd

    def _pop_dead_letter_cmd(self, job_id: str) -> dict[str, Any]:
        return {
            "findAndModify": self._collection_name,
            "query": {"job_id": job_id, "status": "dead_letter"},
            "remove": True,
        }


class SyncMongoDBQueueStore(
    _BaseMongoDBQueueStore,
    SyncQueueStore,
    SyncQueueReleaseCapable,
    SyncQueueCancelRequestCapable,
    SyncQueuePayloadCapable,
):
    """Synchronous MongoDB queue store backed by atomic findAndModify claims."""

    __slots__ = ()

    def __init__(
        self,
        driver: "SyncMongoDBDriver",
        *,
        database: str | None = None,
        notification_source: "SyncNotificationSource | None" = None,
        collection_name: str = "vertebra_queue_jobs",
        lease_collection_name: str | None = None,
        unique_keys_collection_name: str | None = None,
    ) -> None:
        """Initialize the synchronous MongoDB queue store."""
        self._init_mongo_store(
            driver,
            collection_name,
            database=database,
            notification_source=notification_source,
            lease_collection_name=lease_collection_name,
            unique_keys_collection_name=unique_keys_collection_name,
        )

    def ensure_schema(self) -> None:
        """Idempotently create queue, lease, and unique-key collection indexes."""
        for cmd in self._index_commands():
            self._exec_cmd(cmd)

    def enqueue(self, entry: QueueEntry) -> str:
        """Enqueue a single job entry and return its assigned job_id."""
        jid = entry.job_id or uuid.uuid4().hex
        doc = self._entry_to_doc(entry, jid, self._now_ms())
        self._exec_cmd(self._insert_jobs_cmd([doc]))
        if self._notification_source is not None:
            self._notification_source.publish(f"vtb:queue:{entry.queue}", f"wakeup:{jid}")
        return jid

    def enqueue_many(self, entries: Sequence[QueueEntry]) -> list[str]:
        """Bulk-enqueue job entries and return their assigned job_id values."""
        if not entries:
            return []
        jids, docs = self._prepare_enqueue_many(entries)
        self._exec_cmd(self._insert_jobs_cmd(docs))
        if self._notification_source is not None:
            for entry, jid in zip(entries, jids, strict=True):
                self._notification_source.publish(f"vtb:queue:{entry.queue}", f"wakeup:{jid}")
        return jids

    def claim(
        self,
        queues: Sequence[str],
        *,
        limit: int = 1,
        worker_id: str,
        lease_seconds: float = 30.0,
    ) -> list[QueueEntry]:
        """Atomically claim up to limit ready or lease-expired jobs using findAndModify."""
        validate_positive_limit(limit)
        if not queues:
            return []
        now_ms = self._now_ms()
        cmd = self._claim_find_and_modify_cmd(
            queues,
            worker_id=worker_id,
            lease_until_ms=now_ms + int(lease_seconds * 1000),
            now_ms=now_ms,
        )
        claimed: list[QueueEntry] = []
        for _ in range(limit):
            doc = self._exec_cmd(cmd).get("value")
            if doc is None:
                break
            claimed.append(self._doc_to_entry(doc))
        return claimed

    def claim_job(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_seconds: float = 30.0,
        expected_attempt: int | None = None,
    ) -> QueueEntry | None:
        """Atomically claim a specific ready or lease-expired job by job_id."""
        now_ms = self._now_ms()
        doc = self._exec_cmd(
            self._claim_job_find_and_modify_cmd(
                job_id,
                worker_id=worker_id,
                lease_until_ms=now_ms + int(lease_seconds * 1000),
                now_ms=now_ms,
                expected_attempt=expected_attempt,
            )
        ).get("value")
        return self._doc_to_entry(doc) if doc is not None else None

    def ack(self, job_id: str, *, attempt: int, worker_id: str | None = None) -> bool:
        """Mark a fenced (job_id, attempt, worker_id) claim as completed."""
        return self._exec_bool(self._ack_cmd(job_id, attempt=attempt, worker_id=worker_id))

    def nack(
        self,
        job_id: str,
        *,
        attempt: int,
        error: str,
        retry_delay_s: float | None = None,
        worker_id: str | None = None,
    ) -> bool:
        """Record a failed (job_id, attempt, worker_id) execution and schedule retry or dead-lettering."""
        docs = self._find_docs(
            self._collection_name,
            filter={"job_id": job_id},
            projection=_NACK_PROJECTION,
            limit=1,
        )
        doc = docs[0] if docs else None
        if doc is None or not self._can_nack_doc(doc, attempt=attempt, worker_id=worker_id):
            return False
        return self._exec_bool(self._nack_cmd(doc, error=error, retry_delay_s=retry_delay_s, worker_id=worker_id))

    def release(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        delay_seconds: float | None = None,
    ) -> bool:
        """Return a claimed job to ready status without incrementing attempt."""
        return self._exec_bool(
            self._release_cmd(job_id, attempt=attempt, worker_id=worker_id, delay_seconds=delay_seconds)
        )

    def heartbeat(self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> int:
        """Extend the visibility lease for active (job_ids, worker_id) claims."""
        ids = sorted(normalize_job_ids(job_ids))
        return (
            self._exec_count(self._heartbeat_cmd(ids, worker_id=worker_id, lease_seconds=lease_seconds)) if ids else 0
        )

    def request_cancel(self, job_id: str) -> bool:
        """Flag a claimed job as cancel-requested while leaving the claim with its worker."""
        return self._exec_bool(self._request_cancel_cmd(job_id))

    def renew_claims(self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> QueueHeartbeatResult:
        """Renew leases for job_ids and report renewed, missed, and cancel-requested jobs."""
        ids = sorted(normalize_job_ids(job_ids))
        if not ids:
            return QueueHeartbeatResult()
        if self._exec_count(self._heartbeat_cmd(ids, worker_id=worker_id, lease_seconds=lease_seconds)) <= 0:
            return QueueHeartbeatResult(missed_job_ids=frozenset(ids))
        docs = self._find_docs(
            self._collection_name,
            filter={"job_id": {"$in": ids}, "worker_id": worker_id, "status": "claimed"},
            projection={"job_id": 1, "cancel_requested": 1},
        )
        return self._renewal_result(ids, docs)

    def reap_stale(self, *, lease_seconds: float = 300.0) -> int:
        """Reap abandoned in-flight claims back into ready status or dead-letter exhausted attempts."""
        _ = lease_seconds
        now_ms = self._now_ms()
        stale_docs = self._find_docs(
            self._collection_name,
            filter={"status": "claimed", "lease_until_ms": {"$lte": now_ms}},
            projection={"job_id": 1, "attempt": 1, "max_attempts": 1, "error": 1, "last_error": 1},
        )
        if not stale_docs:
            return 0
        return sum(
            self._exec_count(self._reap_stale_batch_cmd(stale_docs[i : i + _REAP_BATCH_SIZE], now_ms))
            for i in range(0, len(stale_docs), _REAP_BATCH_SIZE)
        )

    def promote_scheduled(self, *, limit: int = 100, now_ms: int | None = None) -> int:
        """Promote due scheduled jobs into ready status."""
        validate_positive_limit(limit)
        cutoff_ms = self._now_ms() if now_ms is None else now_ms
        docs = self._find_docs(
            self._collection_name,
            filter={"status": "ready", "scheduled_at_ms": {"$ne": None, "$lte": cutoff_ms}},
            sort={"scheduled_at_ms": 1},
            limit=limit,
            projection={"job_id": 1},
        )
        if not docs:
            return 0
        return self._exec_count(self._promote_scheduled_cmd([str(doc["job_id"]) for doc in docs], cutoff_ms))

    def cancel(self, job_id: str) -> bool:
        """Cancel an enqueued, scheduled, or claimed job."""
        return self.interrupt_task(job_id, error=None)

    def cancel_task(self, job_id: str, *, include_running: bool = False) -> bool:
        """Cancel a queued job, or also interrupt a claimed running job when ``include_running`` is True."""
        return self._exec_bool(self._cancel_task_cmd(job_id, include_running=include_running))

    def cancel_claimed(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        error: str | None = None,
    ) -> bool:
        """Cancel a claimed job fenced by attempt and optional worker identifier."""
        return self._exec_bool(self._cancel_claimed_cmd(job_id, attempt=attempt, worker_id=worker_id, error=error))

    def get_entry(self, job_id: str) -> QueueEntry | None:
        """Retrieve a specific queue entry by job_id."""
        docs = self._find_docs(self._collection_name, filter={"job_id": job_id}, limit=1)
        return self._doc_to_entry(docs[0]) if docs else None

    def get_entry_status(self, job_id: str) -> str | None:
        """Retrieve the stored job status, if present."""
        docs = self._find_docs(self._collection_name, filter={"job_id": job_id}, projection={"status": 1}, limit=1)
        return str(docs[0]["status"]) if docs and docs[0].get("status") is not None else None

    def list_entries(
        self,
        queue: str | None = None,
        *,
        status: str | None = None,
        limit: int = 100,
    ) -> list[QueueEntry]:
        """List queue entries matching optional queue and status up to limit."""
        validate_positive_limit(limit)
        docs = self._find_docs(
            self._collection_name,
            filter=self._list_entries_filter(queue, status),
            sort={"created_at_ms": 1},
            limit=limit,
        )
        return [self._doc_to_entry(doc) for doc in docs]

    def get_statistics(self, queue: str | None = None) -> dict[str, int]:
        """Return aggregated per-status, DLQ, and total counts."""
        docs = self._aggregate_docs(self._statistics_cmd(queue, self._now_ms()))
        return self._parse_statistics_docs(docs)

    def replace_payload(
        self,
        job_id: str,
        *,
        attempt: int,
        expected: bytes,
        payload: bytes,
        status_scope: Literal["unfinished", "unclaimed", "claimed"] = "unfinished",
    ) -> bool:
        """Atomically replace a job's payload when status scope, attempt, and expected bytes match."""
        return self._exec_bool(
            self._replace_payload_cmd(
                job_id, attempt=attempt, expected=expected, payload=payload, status_scope=status_scope
            )
        )

    def cleanup_terminal(self, *, before_ms: int, limit: int | None = None) -> int:
        """Delete terminal queue records completed before before_ms up to limit and prune expired unique keys."""
        if limit is not None:
            validate_positive_limit(limit)
        filt = self._cleanup_terminal_filter(before_ms)
        if limit is None:
            deleted = self._exec_count(self._delete_terminal_cmd(filt))
        else:
            docs = self._find_docs(
                self._collection_name,
                filter=filt,
                sort={"completed_at_ms": 1, "updated_at_ms": 1},
                limit=limit,
                projection={"job_id": 1},
            )
            deleted = (
                self._exec_count(self._delete_terminal_ids_cmd([str(doc["job_id"]) for doc in docs])) if docs else 0
            )
        self._exec_cmd(self._delete_expired_unique_keys_cmd(before_ms))
        return deleted

    def pop_dead_letter(self, job_id: str) -> QueueEntry | None:
        """Atomically remove and return a dead-lettered queue entry by job_id."""
        doc = self._exec_cmd(self._pop_dead_letter_cmd(job_id)).get("value")
        return self._doc_to_entry(doc) if doc is not None else None

    def get_entry_by_key(self, key: str, *, queue: str | None = None) -> QueueEntry | None:
        """Retrieve a queue entry matching idempotency key and optional queue."""
        key_docs = self._find_docs(
            self._unique_keys_collection_name,
            filter={"unique_key": key},
            projection={"job_id": 1},
            limit=1,
        )
        if key_docs and key_docs[0].get("job_id") is not None:
            job_filt: dict[str, Any] = {"job_id": str(key_docs[0]["job_id"])}
            if queue is not None:
                job_filt["queue"] = queue
            matched = self._find_docs(self._collection_name, filter=job_filt, limit=1)
            if matched:
                return self._doc_to_entry(matched[0])
        docs = self._find_docs(
            self._collection_name,
            filter=self._entry_by_key_header_filter(key, queue),
            sort={"created_at_ms": -1},
            limit=1,
        )
        return self._doc_to_entry(docs[0]) if docs else None

    def reserve_identity(
        self,
        key: str,
        *,
        job_id: str,
        task_name: str,
        ttl_seconds: float | None = None,
    ) -> QueueReservation | None:
        """Acquire a single-winner reservation, returning None when acquired or the existing owner."""
        for _ in range(_IDENTITY_MAX_RETRIES):
            now_ms = self._now_ms()
            expires_at_ms = now_ms + int(ttl_seconds * 1000) if ttl_seconds is not None else None
            doc = self._identity_doc(
                key, job_id=job_id, task_name=task_name, expires_at_ms=expires_at_ms, now_ms=now_ms
            )
            if self._try_insert_unique(self._insert_unique_key_cmd(doc)):
                return None
            replace_reply = self._exec_cmd(
                self._takeover_unique_key_cmd(
                    key, job_id=job_id, task_name=task_name, expires_at_ms=expires_at_ms, now_ms=now_ms
                )
            )
            if replace_reply.get("value") is not None:
                return None
            existing = self.get_reservation(key)
            if existing is not None:
                return existing
        msg = f"Failed to resolve identity reservation for key {key!r} after {_IDENTITY_MAX_RETRIES} attempts"
        raise RuntimeError(msg)

    def get_reservation(self, key: str) -> QueueReservation | None:
        """Retrieve an active identity reservation for key, or None."""
        docs = self._find_docs(
            self._unique_keys_collection_name,
            filter=self._active_reservation_filter(key, self._now_ms()),
            limit=1,
        )
        return row_to_reservation(docs[0]) if docs else None

    def reset_identity(self, key: str, *, expected_job_id: str | None = None) -> bool:
        """Release an identity reservation, optionally fenced by expected_job_id."""
        return self._exec_bool(self._reset_identity_cmd(key, expected_job_id=expected_job_id))

    def assign_worker(self, job_id: str, *, worker_id: str, attempt: int) -> bool:
        """Record worker_id assignment for an active fenced claim."""
        return self._exec_bool(self._assign_worker_cmd(job_id, worker_id=worker_id, attempt=attempt))

    def touch_heartbeats(self, job_ids: Sequence[str], *, heartbeat_at_ms: int) -> int:
        """Update heartbeat_at_ms for active claimed jobs and return updated count."""
        ids = sorted(normalize_job_ids(job_ids))
        return self._exec_count(self._touch_heartbeats_cmd(ids, heartbeat_at_ms=heartbeat_at_ms)) if ids else 0

    def null_heartbeats(self, job_ids: Sequence[str]) -> int:
        """Clear heartbeat_at_ms for the given job_ids and return updated count."""
        ids = sorted(normalize_job_ids(job_ids))
        return self._exec_count(self._null_heartbeats_cmd(ids)) if ids else 0

    def interrupt_task(self, job_id: str, *, error: str | None = None) -> bool:
        """Interrupt a pending or running job with optional error detail."""
        return self._exec_bool(self._interrupt_task_cmd(job_id, error=error))

    def expire_overdue(self, *, now_ms: int, limit: int | None = None) -> int:
        """Mark overdue jobs with expires_at_ms <= now_ms as expired up to limit."""
        if limit is not None:
            validate_positive_limit(limit)
        filt = self._expire_overdue_filter(now_ms)
        if limit is not None:
            docs = self._find_docs(
                self._collection_name,
                filter=filt,
                sort={"expires_at_ms": 1},
                limit=limit,
                projection={"job_id": 1},
            )
            if not docs:
                return 0
            filt["job_id"] = {"$in": [str(doc["job_id"]) for doc in docs]}
        return self._exec_count(self._expire_overdue_cmd(filt, now_ms))

    def next_due_delay(self, queues: Sequence[str]) -> float | None:
        """Return the delay in seconds until the next scheduled job is due, or None."""
        if not queues:
            return None
        now_ms = self._now_ms()
        docs = self._find_docs(
            self._collection_name,
            filter=self._next_due_delay_filter(queues, now_ms),
            sort={"scheduled_at_ms": 1},
            limit=1,
            projection={"scheduled_at_ms": 1},
        )
        return compute_next_due_delay(docs[0].get("scheduled_at_ms") if docs else None, now_ms)

    def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
        """Reserve an idempotency key for ttl_seconds."""
        for _ in range(_IDENTITY_MAX_RETRIES):
            now_ms = self._now_ms()
            expires_at_ms = now_ms + int(ttl_seconds * 1000)
            doc = self._identity_doc(key, job_id=None, task_name=None, expires_at_ms=expires_at_ms, now_ms=now_ms)
            if self._try_insert_unique(self._insert_unique_key_cmd(doc)):
                return True
            replace_reply = self._exec_cmd(
                self._takeover_unique_key_cmd(
                    key, job_id=None, task_name=None, expires_at_ms=expires_at_ms, now_ms=now_ms
                )
            )
            if replace_reply.get("value") is not None:
                return True
            active_docs = self._find_docs(
                self._unique_keys_collection_name,
                filter={"unique_key": key},
                projection={"expires_at_ms": 1},
                limit=1,
            )
            if active_docs:
                exp = active_docs[0].get("expires_at_ms")
                if exp is None or int(exp) > now_ms:
                    return False
        return False

    def release_unique_key(self, key: str) -> bool:
        """Release an idempotency key reservation."""
        return self.reset_identity(key, expected_job_id=None)

    def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        """Attempt to acquire a distributed leader lease for a cron or coordination slot."""
        now_ms = self._now_ms()
        expires_at_ms = now_ms + int(ttl_seconds * 1000)
        update_reply = self._exec_cmd(
            self._acquire_lease_find_and_modify_cmd(
                lease_key, owner_id=owner_id, expires_at_ms=expires_at_ms, now_ms=now_ms
            )
        )
        if update_reply.get("value") is not None:
            return True
        return self._try_insert_unique(
            self._insert_lease_cmd(lease_key, owner_id=owner_id, expires_at_ms=expires_at_ms)
        )

    def release_lease(self, lease_key: str, *, owner_id: str) -> bool:
        """Release a held distributed leader lease."""
        return self._exec_bool(self._release_lease_cmd(lease_key, owner_id=owner_id))

    def close(self) -> None:
        """Close the backing MongoDB driver."""
        self._driver.close()

    def _run_cmd(self, command: Mapping[str, Any]) -> dict[str, Any]:
        return dict(self._driver.run_command(command, database=self._database))

    def _exec_cmd(self, command: Mapping[str, Any]) -> dict[str, Any]:
        reply = self._run_cmd(command)
        _raise_on_write_errors(reply)
        return reply

    def _exec_count(self, command: Mapping[str, Any]) -> int:
        return int(self._exec_cmd(command).get("n", 0))

    def _exec_bool(self, command: Mapping[str, Any]) -> bool:
        return self._exec_count(command) > 0

    def _try_insert_unique(self, command: Mapping[str, Any]) -> bool:
        try:
            reply = self._run_cmd(command)
        except (IntegrityError, DatabaseError) as exc:
            if _is_duplicate_key_error(exc):
                return False
            raise
        if _extract_duplicate_key_write_error(reply):
            return False
        _raise_on_write_errors(reply)
        return True

    def _find_docs(
        self,
        collection: str,
        *,
        filter: Mapping[str, Any] | None = None,
        projection: Mapping[str, Any] | None = None,
        sort: Mapping[str, Any] | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        reply = self._exec_cmd(self._find_cmd(collection, filter=filter, projection=projection, sort=sort, limit=limit))
        cursor = reply.get("cursor") or {}
        docs = [dict(doc) for doc in cursor.get("firstBatch") or ()]
        cursor_id = cursor.get("id") or 0
        try:
            while cursor_id and (limit is None or len(docs) < limit):
                more = self._exec_cmd({"getMore": cursor_id, "collection": collection})
                next_cursor = more.get("cursor") or {}
                docs.extend(dict(doc) for doc in next_cursor.get("nextBatch") or ())
                cursor_id = next_cursor.get("id") or 0
        finally:
            if cursor_id:
                with contextlib.suppress(Exception):
                    self._run_cmd({"killCursors": collection, "cursors": [cursor_id]})
        return docs[:limit] if limit is not None else docs

    def _aggregate_docs(self, command: Mapping[str, Any]) -> list[dict[str, Any]]:
        reply = self._exec_cmd(command)
        cursor = reply.get("cursor") or {}
        docs = [dict(doc) for doc in cursor.get("firstBatch") or ()]
        cursor_id = cursor.get("id") or 0
        try:
            while cursor_id:
                more = self._exec_cmd({"getMore": cursor_id, "collection": self._collection_name})
                next_cursor = more.get("cursor") or {}
                docs.extend(dict(doc) for doc in next_cursor.get("nextBatch") or ())
                cursor_id = next_cursor.get("id") or 0
        finally:
            if cursor_id:
                with contextlib.suppress(Exception):
                    self._run_cmd({"killCursors": self._collection_name, "cursors": [cursor_id]})
        return docs


class AsyncMongoDBQueueStore(
    _BaseMongoDBQueueStore,
    AsyncQueueStore,
    AsyncQueueReleaseCapable,
    AsyncQueueCancelRequestCapable,
    AsyncQueuePayloadCapable,
):
    """Asynchronous MongoDB queue store backed by atomic findAndModify claims."""

    __slots__ = ()

    def __init__(
        self,
        driver: "AsyncMongoDBDriver",
        *,
        database: str | None = None,
        notification_source: "AsyncNotificationSource | None" = None,
        collection_name: str = "vertebra_queue_jobs",
        lease_collection_name: str | None = None,
        unique_keys_collection_name: str | None = None,
    ) -> None:
        """Initialize the asynchronous MongoDB queue store."""
        self._init_mongo_store(
            driver,
            collection_name,
            database=database,
            notification_source=notification_source,
            lease_collection_name=lease_collection_name,
            unique_keys_collection_name=unique_keys_collection_name,
        )

    async def ensure_schema(self) -> None:
        """Idempotently create queue, lease, and unique-key collection indexes."""
        for cmd in self._index_commands():
            await self._exec_cmd(cmd)

    async def enqueue(self, entry: QueueEntry) -> str:
        """Enqueue a single job entry and return its assigned job_id."""
        jid = entry.job_id or uuid.uuid4().hex
        doc = self._entry_to_doc(entry, jid, self._now_ms())
        await self._exec_cmd(self._insert_jobs_cmd([doc]))
        if self._notification_source is not None:
            await self._notification_source.publish(f"vtb:queue:{entry.queue}", f"wakeup:{jid}")
        return jid

    async def enqueue_many(self, entries: Sequence[QueueEntry]) -> list[str]:
        """Bulk-enqueue job entries and return their assigned job_id values."""
        if not entries:
            return []
        jids, docs = self._prepare_enqueue_many(entries)
        await self._exec_cmd(self._insert_jobs_cmd(docs))
        if self._notification_source is not None:
            for entry, jid in zip(entries, jids, strict=True):
                await self._notification_source.publish(f"vtb:queue:{entry.queue}", f"wakeup:{jid}")
        return jids

    async def claim(
        self,
        queues: Sequence[str],
        *,
        limit: int = 1,
        worker_id: str,
        lease_seconds: float = 30.0,
    ) -> list[QueueEntry]:
        """Atomically claim up to limit ready or lease-expired jobs using findAndModify."""
        validate_positive_limit(limit)
        if not queues:
            return []
        now_ms = self._now_ms()
        cmd = self._claim_find_and_modify_cmd(
            queues,
            worker_id=worker_id,
            lease_until_ms=now_ms + int(lease_seconds * 1000),
            now_ms=now_ms,
        )
        claimed: list[QueueEntry] = []
        for _ in range(limit):
            doc = (await self._exec_cmd(cmd)).get("value")
            if doc is None:
                break
            claimed.append(self._doc_to_entry(doc))
        return claimed

    async def claim_job(
        self,
        job_id: str,
        *,
        worker_id: str,
        lease_seconds: float = 30.0,
        expected_attempt: int | None = None,
    ) -> QueueEntry | None:
        """Atomically claim a specific ready or lease-expired job by job_id."""
        now_ms = self._now_ms()
        doc = (
            await self._exec_cmd(
                self._claim_job_find_and_modify_cmd(
                    job_id,
                    worker_id=worker_id,
                    lease_until_ms=now_ms + int(lease_seconds * 1000),
                    now_ms=now_ms,
                    expected_attempt=expected_attempt,
                )
            )
        ).get("value")
        return self._doc_to_entry(doc) if doc is not None else None

    async def ack(self, job_id: str, *, attempt: int, worker_id: str | None = None) -> bool:
        """Mark a fenced (job_id, attempt, worker_id) claim as completed."""
        return await self._exec_bool(self._ack_cmd(job_id, attempt=attempt, worker_id=worker_id))

    async def nack(
        self,
        job_id: str,
        *,
        attempt: int,
        error: str,
        retry_delay_s: float | None = None,
        worker_id: str | None = None,
    ) -> bool:
        """Record a failed (job_id, attempt, worker_id) execution and schedule retry or dead-lettering."""
        docs = await self._find_docs(
            self._collection_name,
            filter={"job_id": job_id},
            projection=_NACK_PROJECTION,
            limit=1,
        )
        doc = docs[0] if docs else None
        if doc is None or not self._can_nack_doc(doc, attempt=attempt, worker_id=worker_id):
            return False
        return await self._exec_bool(self._nack_cmd(doc, error=error, retry_delay_s=retry_delay_s, worker_id=worker_id))

    async def release(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        delay_seconds: float | None = None,
    ) -> bool:
        """Return a claimed job to ready status without incrementing attempt."""
        return await self._exec_bool(
            self._release_cmd(job_id, attempt=attempt, worker_id=worker_id, delay_seconds=delay_seconds)
        )

    async def heartbeat(self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float) -> int:
        """Extend the visibility lease for active (job_ids, worker_id) claims."""
        ids = sorted(normalize_job_ids(job_ids))
        if not ids:
            return 0
        return await self._exec_count(self._heartbeat_cmd(ids, worker_id=worker_id, lease_seconds=lease_seconds))

    async def request_cancel(self, job_id: str) -> bool:
        """Flag a claimed job as cancel-requested while leaving the claim with its worker."""
        return await self._exec_bool(self._request_cancel_cmd(job_id))

    async def renew_claims(
        self, job_ids: Sequence[str], *, worker_id: str, lease_seconds: float
    ) -> QueueHeartbeatResult:
        """Renew leases for job_ids and report renewed, missed, and cancel-requested jobs."""
        ids = sorted(normalize_job_ids(job_ids))
        if not ids:
            return QueueHeartbeatResult()
        if await self._exec_count(self._heartbeat_cmd(ids, worker_id=worker_id, lease_seconds=lease_seconds)) <= 0:
            return QueueHeartbeatResult(missed_job_ids=frozenset(ids))
        docs = await self._find_docs(
            self._collection_name,
            filter={"job_id": {"$in": ids}, "worker_id": worker_id, "status": "claimed"},
            projection={"job_id": 1, "cancel_requested": 1},
        )
        return self._renewal_result(ids, docs)

    async def reap_stale(self, *, lease_seconds: float = 300.0) -> int:
        """Reap abandoned in-flight claims back into ready status or dead-letter exhausted attempts."""
        _ = lease_seconds
        now_ms = self._now_ms()
        stale_docs = await self._find_docs(
            self._collection_name,
            filter={"status": "claimed", "lease_until_ms": {"$lte": now_ms}},
            projection={"job_id": 1, "attempt": 1, "max_attempts": 1, "error": 1, "last_error": 1},
        )
        if not stale_docs:
            return 0
        reaped = 0
        for i in range(0, len(stale_docs), _REAP_BATCH_SIZE):
            reaped += await self._exec_count(self._reap_stale_batch_cmd(stale_docs[i : i + _REAP_BATCH_SIZE], now_ms))
        return reaped

    async def promote_scheduled(self, *, limit: int = 100, now_ms: int | None = None) -> int:
        """Promote due scheduled jobs into ready status."""
        validate_positive_limit(limit)
        cutoff_ms = self._now_ms() if now_ms is None else now_ms
        docs = await self._find_docs(
            self._collection_name,
            filter={"status": "ready", "scheduled_at_ms": {"$ne": None, "$lte": cutoff_ms}},
            sort={"scheduled_at_ms": 1},
            limit=limit,
            projection={"job_id": 1},
        )
        if not docs:
            return 0
        return await self._exec_count(self._promote_scheduled_cmd([str(doc["job_id"]) for doc in docs], cutoff_ms))

    async def cancel(self, job_id: str) -> bool:
        """Cancel an enqueued, scheduled, or claimed job."""
        return await self.interrupt_task(job_id, error=None)

    async def cancel_task(self, job_id: str, *, include_running: bool = False) -> bool:
        """Cancel a queued job, or also interrupt a claimed running job when ``include_running`` is True."""
        return await self._exec_bool(self._cancel_task_cmd(job_id, include_running=include_running))

    async def cancel_claimed(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        error: str | None = None,
    ) -> bool:
        """Cancel a claimed job fenced by attempt and optional worker identifier."""
        return await self._exec_bool(
            self._cancel_claimed_cmd(job_id, attempt=attempt, worker_id=worker_id, error=error)
        )

    async def get_entry(self, job_id: str) -> QueueEntry | None:
        """Retrieve a specific queue entry by job_id."""
        docs = await self._find_docs(self._collection_name, filter={"job_id": job_id}, limit=1)
        return self._doc_to_entry(docs[0]) if docs else None

    async def get_entry_status(self, job_id: str) -> str | None:
        """Retrieve the stored job status, if present."""
        docs = await self._find_docs(
            self._collection_name, filter={"job_id": job_id}, projection={"status": 1}, limit=1
        )
        return str(docs[0]["status"]) if docs and docs[0].get("status") is not None else None

    async def list_entries(
        self,
        queue: str | None = None,
        *,
        status: str | None = None,
        limit: int = 100,
    ) -> list[QueueEntry]:
        """List queue entries matching optional queue and status up to limit."""
        validate_positive_limit(limit)
        docs = await self._find_docs(
            self._collection_name,
            filter=self._list_entries_filter(queue, status),
            sort={"created_at_ms": 1},
            limit=limit,
        )
        return [self._doc_to_entry(doc) for doc in docs]

    async def get_statistics(self, queue: str | None = None) -> dict[str, int]:
        """Return aggregated per-status, DLQ, and total counts."""
        docs = await self._aggregate_docs(self._statistics_cmd(queue, self._now_ms()))
        return self._parse_statistics_docs(docs)

    async def replace_payload(
        self,
        job_id: str,
        *,
        attempt: int,
        expected: bytes,
        payload: bytes,
        status_scope: Literal["unfinished", "unclaimed", "claimed"] = "unfinished",
    ) -> bool:
        """Atomically replace a job's payload when status scope, attempt, and expected bytes match."""
        return await self._exec_bool(
            self._replace_payload_cmd(
                job_id, attempt=attempt, expected=expected, payload=payload, status_scope=status_scope
            )
        )

    async def cleanup_terminal(self, *, before_ms: int, limit: int | None = None) -> int:
        """Delete terminal queue records completed before before_ms up to limit and prune expired unique keys."""
        if limit is not None:
            validate_positive_limit(limit)
        filt = self._cleanup_terminal_filter(before_ms)
        if limit is None:
            deleted = await self._exec_count(self._delete_terminal_cmd(filt))
        else:
            docs = await self._find_docs(
                self._collection_name,
                filter=filt,
                sort={"completed_at_ms": 1, "updated_at_ms": 1},
                limit=limit,
                projection={"job_id": 1},
            )
            deleted = (
                await self._exec_count(self._delete_terminal_ids_cmd([str(doc["job_id"]) for doc in docs]))
                if docs
                else 0
            )
        await self._exec_cmd(self._delete_expired_unique_keys_cmd(before_ms))
        return deleted

    async def pop_dead_letter(self, job_id: str) -> QueueEntry | None:
        """Atomically remove and return a dead-lettered queue entry by job_id."""
        doc = (await self._exec_cmd(self._pop_dead_letter_cmd(job_id))).get("value")
        return self._doc_to_entry(doc) if doc is not None else None

    async def get_entry_by_key(self, key: str, *, queue: str | None = None) -> QueueEntry | None:
        """Retrieve a queue entry matching idempotency key and optional queue."""
        key_docs = await self._find_docs(
            self._unique_keys_collection_name,
            filter={"unique_key": key},
            projection={"job_id": 1},
            limit=1,
        )
        if key_docs and key_docs[0].get("job_id") is not None:
            job_filt: dict[str, Any] = {"job_id": str(key_docs[0]["job_id"])}
            if queue is not None:
                job_filt["queue"] = queue
            matched = await self._find_docs(self._collection_name, filter=job_filt, limit=1)
            if matched:
                return self._doc_to_entry(matched[0])
        docs = await self._find_docs(
            self._collection_name,
            filter=self._entry_by_key_header_filter(key, queue),
            sort={"created_at_ms": -1},
            limit=1,
        )
        return self._doc_to_entry(docs[0]) if docs else None

    async def reserve_identity(
        self,
        key: str,
        *,
        job_id: str,
        task_name: str,
        ttl_seconds: float | None = None,
    ) -> QueueReservation | None:
        """Acquire a single-winner reservation, returning None when acquired or the existing owner."""
        for _ in range(_IDENTITY_MAX_RETRIES):
            now_ms = self._now_ms()
            expires_at_ms = now_ms + int(ttl_seconds * 1000) if ttl_seconds is not None else None
            doc = self._identity_doc(
                key, job_id=job_id, task_name=task_name, expires_at_ms=expires_at_ms, now_ms=now_ms
            )
            if await self._try_insert_unique(self._insert_unique_key_cmd(doc)):
                return None
            replace_reply = await self._exec_cmd(
                self._takeover_unique_key_cmd(
                    key, job_id=job_id, task_name=task_name, expires_at_ms=expires_at_ms, now_ms=now_ms
                )
            )
            if replace_reply.get("value") is not None:
                return None
            existing = await self.get_reservation(key)
            if existing is not None:
                return existing
        msg = f"Failed to resolve identity reservation for key {key!r} after {_IDENTITY_MAX_RETRIES} attempts"
        raise RuntimeError(msg)

    async def get_reservation(self, key: str) -> QueueReservation | None:
        """Retrieve an active identity reservation for key, or None."""
        docs = await self._find_docs(
            self._unique_keys_collection_name,
            filter=self._active_reservation_filter(key, self._now_ms()),
            limit=1,
        )
        return row_to_reservation(docs[0]) if docs else None

    async def reset_identity(self, key: str, *, expected_job_id: str | None = None) -> bool:
        """Release an identity reservation, optionally fenced by expected_job_id."""
        return await self._exec_bool(self._reset_identity_cmd(key, expected_job_id=expected_job_id))

    async def assign_worker(self, job_id: str, *, worker_id: str, attempt: int) -> bool:
        """Record worker_id assignment for an active fenced claim."""
        return await self._exec_bool(self._assign_worker_cmd(job_id, worker_id=worker_id, attempt=attempt))

    async def touch_heartbeats(self, job_ids: Sequence[str], *, heartbeat_at_ms: int) -> int:
        """Update heartbeat_at_ms for active claimed jobs and return updated count."""
        ids = sorted(normalize_job_ids(job_ids))
        if not ids:
            return 0
        return await self._exec_count(self._touch_heartbeats_cmd(ids, heartbeat_at_ms=heartbeat_at_ms))

    async def null_heartbeats(self, job_ids: Sequence[str]) -> int:
        """Clear heartbeat_at_ms for the given job_ids and return updated count."""
        ids = sorted(normalize_job_ids(job_ids))
        return await self._exec_count(self._null_heartbeats_cmd(ids)) if ids else 0

    async def interrupt_task(self, job_id: str, *, error: str | None = None) -> bool:
        """Interrupt a pending or running job with optional error detail."""
        return await self._exec_bool(self._interrupt_task_cmd(job_id, error=error))

    async def expire_overdue(self, *, now_ms: int, limit: int | None = None) -> int:
        """Mark overdue jobs with expires_at_ms <= now_ms as expired up to limit."""
        if limit is not None:
            validate_positive_limit(limit)
        filt = self._expire_overdue_filter(now_ms)
        if limit is not None:
            docs = await self._find_docs(
                self._collection_name,
                filter=filt,
                sort={"expires_at_ms": 1},
                limit=limit,
                projection={"job_id": 1},
            )
            if not docs:
                return 0
            filt["job_id"] = {"$in": [str(doc["job_id"]) for doc in docs]}
        return await self._exec_count(self._expire_overdue_cmd(filt, now_ms))

    async def next_due_delay(self, queues: Sequence[str]) -> float | None:
        """Return the delay in seconds until the next scheduled job is due, or None."""
        if not queues:
            return None
        now_ms = self._now_ms()
        docs = await self._find_docs(
            self._collection_name,
            filter=self._next_due_delay_filter(queues, now_ms),
            sort={"scheduled_at_ms": 1},
            limit=1,
            projection={"scheduled_at_ms": 1},
        )
        return compute_next_due_delay(docs[0].get("scheduled_at_ms") if docs else None, now_ms)

    async def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
        """Reserve an idempotency key for ttl_seconds."""
        for _ in range(_IDENTITY_MAX_RETRIES):
            now_ms = self._now_ms()
            expires_at_ms = now_ms + int(ttl_seconds * 1000)
            doc = self._identity_doc(key, job_id=None, task_name=None, expires_at_ms=expires_at_ms, now_ms=now_ms)
            if await self._try_insert_unique(self._insert_unique_key_cmd(doc)):
                return True
            replace_reply = await self._exec_cmd(
                self._takeover_unique_key_cmd(
                    key, job_id=None, task_name=None, expires_at_ms=expires_at_ms, now_ms=now_ms
                )
            )
            if replace_reply.get("value") is not None:
                return True
            active_docs = await self._find_docs(
                self._unique_keys_collection_name,
                filter={"unique_key": key},
                projection={"expires_at_ms": 1},
                limit=1,
            )
            if active_docs:
                exp = active_docs[0].get("expires_at_ms")
                if exp is None or int(exp) > now_ms:
                    return False
        return False

    async def release_unique_key(self, key: str) -> bool:
        """Release an idempotency key reservation."""
        return await self.reset_identity(key, expected_job_id=None)

    async def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        """Attempt to acquire a distributed leader lease for a cron or coordination slot."""
        now_ms = self._now_ms()
        expires_at_ms = now_ms + int(ttl_seconds * 1000)
        update_reply = await self._exec_cmd(
            self._acquire_lease_find_and_modify_cmd(
                lease_key, owner_id=owner_id, expires_at_ms=expires_at_ms, now_ms=now_ms
            )
        )
        if update_reply.get("value") is not None:
            return True
        return await self._try_insert_unique(
            self._insert_lease_cmd(lease_key, owner_id=owner_id, expires_at_ms=expires_at_ms)
        )

    async def release_lease(self, lease_key: str, *, owner_id: str) -> bool:
        """Release a held distributed leader lease."""
        return await self._exec_bool(self._release_lease_cmd(lease_key, owner_id=owner_id))

    async def aclose(self) -> None:
        """Close the backing MongoDB driver."""
        await self._driver.aclose()

    async def _run_cmd(self, command: Mapping[str, Any]) -> dict[str, Any]:
        return dict(await self._driver.run_command(command, database=self._database))

    async def _exec_cmd(self, command: Mapping[str, Any]) -> dict[str, Any]:
        reply = await self._run_cmd(command)
        _raise_on_write_errors(reply)
        return reply

    async def _exec_count(self, command: Mapping[str, Any]) -> int:
        return int((await self._exec_cmd(command)).get("n", 0))

    async def _exec_bool(self, command: Mapping[str, Any]) -> bool:
        return (await self._exec_count(command)) > 0

    async def _try_insert_unique(self, command: Mapping[str, Any]) -> bool:
        try:
            reply = await self._run_cmd(command)
        except (IntegrityError, DatabaseError) as exc:
            if _is_duplicate_key_error(exc):
                return False
            raise
        if _extract_duplicate_key_write_error(reply):
            return False
        _raise_on_write_errors(reply)
        return True

    async def _find_docs(
        self,
        collection: str,
        *,
        filter: Mapping[str, Any] | None = None,
        projection: Mapping[str, Any] | None = None,
        sort: Mapping[str, Any] | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        reply = await self._exec_cmd(
            self._find_cmd(collection, filter=filter, projection=projection, sort=sort, limit=limit)
        )
        cursor = reply.get("cursor") or {}
        docs = [dict(doc) for doc in cursor.get("firstBatch") or ()]
        cursor_id = cursor.get("id") or 0
        try:
            while cursor_id and (limit is None or len(docs) < limit):
                more = await self._exec_cmd({"getMore": cursor_id, "collection": collection})
                next_cursor = more.get("cursor") or {}
                docs.extend(dict(doc) for doc in next_cursor.get("nextBatch") or ())
                cursor_id = next_cursor.get("id") or 0
        finally:
            if cursor_id:
                with contextlib.suppress(Exception):
                    await self._run_cmd({"killCursors": collection, "cursors": [cursor_id]})
        return docs[:limit] if limit is not None else docs

    async def _aggregate_docs(self, command: Mapping[str, Any]) -> list[dict[str, Any]]:
        reply = await self._exec_cmd(command)
        cursor = reply.get("cursor") or {}
        docs = [dict(doc) for doc in cursor.get("firstBatch") or ()]
        cursor_id = cursor.get("id") or 0
        try:
            while cursor_id:
                more = await self._exec_cmd({"getMore": cursor_id, "collection": self._collection_name})
                next_cursor = more.get("cursor") or {}
                docs.extend(dict(doc) for doc in next_cursor.get("nextBatch") or ())
                cursor_id = next_cursor.get("id") or 0
        finally:
            if cursor_id:
                with contextlib.suppress(Exception):
                    await self._run_cmd({"killCursors": self._collection_name, "cursors": [cursor_id]})
        return docs


def _validate_collection_name(name: str, field_name: str) -> str:
    """Validate that a MongoDB collection name is non-empty and free of whitespace or null bytes."""
    if not name or not name.strip() or any(ch.isspace() for ch in name) or "\x00" in name:
        msg = f"{field_name} must be a valid non-empty MongoDB collection name, got {name!r}"
        raise ValueError(msg)
    return name


def _is_duplicate_key_error(exc: BaseException) -> bool:
    """Return True when an exception represents a MongoDB duplicate-key violation."""
    if isinstance(exc, IntegrityError):
        return True
    if isinstance(exc, DatabaseError):
        vendor_code = getattr(exc, "vendor_code", None)
        if vendor_code in _DUPLICATE_KEY_CODES:
            return True
        lowered = str(exc).lower()
        return "duplicate key" in lowered or "e11000" in lowered
    return False


def _extract_duplicate_key_write_error(reply: Mapping[str, Any]) -> bool:
    """Return True when a MongoDB write reply contains a duplicate-key write error."""
    write_errors = reply.get("writeErrors")
    if not isinstance(write_errors, Sequence) or isinstance(write_errors, (str, bytes)):
        return False
    for err in write_errors:
        if not isinstance(err, Mapping):
            continue
        code = err.get("code")
        if code in _DUPLICATE_KEY_CODES:
            return True
        errmsg = str(err.get("errmsg", "")).lower()
        if "duplicate key" in errmsg or "e11000" in errmsg:
            return True
    return False


def _raise_on_write_errors(reply: Mapping[str, Any]) -> None:
    """Raise IntegrityError or DatabaseError when a MongoDB reply reports errors or ok != 1."""
    if _extract_duplicate_key_write_error(reply):
        msg = "MongoDB duplicate key violation"
        raise IntegrityError(msg)
    write_errors = reply.get("writeErrors")
    if isinstance(write_errors, Sequence) and not isinstance(write_errors, (str, bytes)) and write_errors:
        first = write_errors[0]
        detail = first.get("errmsg", first) if isinstance(first, Mapping) else first
        msg = f"MongoDB write error: {detail}"
        raise DatabaseError(msg)
    write_concern_error = reply.get("writeConcernError")
    if write_concern_error:
        detail = (
            write_concern_error.get("errmsg", write_concern_error)
            if isinstance(write_concern_error, Mapping)
            else write_concern_error
        )
        msg = f"MongoDB write concern error: {detail}"
        raise DatabaseError(msg)
    if reply.get("ok", 1) != 1:
        msg = f"MongoDB command failed: {reply.get('errmsg', 'unknown error')}"
        raise DatabaseError(msg)
