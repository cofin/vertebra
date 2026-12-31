"""Unit tests for Valkey queue backend validation and sync/async Valkey queue store lifecycle."""

import collections
import sys
import time
from collections.abc import Sequence
from typing import Any, Literal, cast

import pytest

import vertebra.db.driver.resp_queue as resp_queue_store_mod
import vertebra.framework.queues.backends.resp as resp_queue_mod
from tests._support import settle
from vertebra.db.adapters.valkey import (
    AsyncValkeyQueueStore,
    SyncValkeyQueueStore,
)
from vertebra.db.adapters.valkey.driver import (
    AsyncValkeyQueueStore as DirectAsyncValkeyQueueStore,
)
from vertebra.db.adapters.valkey.driver import (
    SyncValkeyQueueStore as DirectSyncValkeyQueueStore,
)
from vertebra.db.driver import (
    AsyncQueueStore,
    QueueEntry,
    QueueHeartbeatResult,
    QueueReservation,
    SyncQueueStore,
)
from vertebra.db.driver.capabilities import (
    AsyncQueueCancelRequestCapable,
    AsyncQueuePayloadCapable,
    SyncQueueCancelRequestCapable,
    SyncQueuePayloadCapable,
)
from vertebra.framework.queues import QueueConfig, ValkeyQueueBackend
from vertebra.typing import (
    ImproperConfigurationError,
    MissingDependencyError,
    reset_dependency_cache,
)
from vertebra.utils.serializers import decode_json, encode_json


class _ValkeyInMemoryRESPDriver:
    """In-memory RESP command and Lua test double for ValkeyQueueStore tests."""

    def __init__(self) -> None:
        self.hashes: dict[str, dict[str, str]] = collections.defaultdict(dict)
        self.zsets: dict[str, dict[str, float]] = collections.defaultdict(dict)
        self.kv: dict[str, tuple[str, float | None]] = {}
        self.seq: int = 0
        self.closed: bool = False

    def _get_kv(self, key: str) -> str | None:
        item = self.kv.get(key)
        if item is None:
            return None
        val, exp = item
        if exp is not None and exp <= time.time():
            del self.kv[key]
            return None
        return val

    def execute_command(self, *parts: Any) -> Any:
        """Execute a simulated synchronous RESP command."""
        cmd = str(parts[0]).upper()
        if cmd == "HGET":
            return self.hashes[str(parts[1])].get(str(parts[2]))
        if cmd == "HMGET":
            h = self.hashes[str(parts[1])]
            return [h.get(str(f)) for f in parts[2:]]
        if cmd == "GET":
            return self._get_kv(str(parts[1]))
        if cmd == "SET":
            key, val = str(parts[1]), str(parts[2])
            nx = "NX" in parts[3:]
            px: int | None = None
            for idx, token in enumerate(parts[3:], start=3):
                if str(token).upper() == "PX" and idx + 1 < len(parts):
                    px = int(parts[idx + 1])
            if nx and self._get_kv(key) is not None:
                return False
            self.kv[key] = (val, time.time() + (px / 1000.0) if px is not None else None)
            return True
        if cmd == "DEL":
            return 1 if self.kv.pop(str(parts[1]), None) is not None else 0
        if cmd == "ZRANGE":
            zset = self.zsets[str(parts[1])]
            ordered = sorted(zset.items(), key=lambda pair: (pair[1], pair[0]))
            if "WITHSCORES" in parts:
                out: list[Any] = []
                for member, score in ordered:
                    out.extend((member, score))
                return out
            return [member for member, _ in ordered]
        msg = f"Unsupported command {cmd}"
        raise NotImplementedError(msg)

    def eval_script(
        self,
        script: str,
        keys: Sequence[str] = (),
        args: Sequence[Any] = (),
    ) -> Any:
        """Execute a simulated Lua queue-store script atomically."""
        if script is resp_queue_store_mod._STORE_ENQUEUE_LUA:
            jobs_key, order_key, _seq_key, sched_key, exp_key, by_key_hash, ready_key = keys
            jid, queue, record_json, now_ms_s, sched_s, prio_s, exp_s, idem_key = (str(a) for a in args)
            self.seq += 1
            data = decode_json(record_json.encode("utf-8"))
            data["seq"] = self.seq
            self.hashes[jobs_key][jid] = encode_json(data)
            self.zsets[order_key][jid] = float(self.seq)
            if sched_s and int(sched_s) > int(now_ms_s):
                self.zsets[sched_key][jid] = float(sched_s)
            else:
                self.zsets[ready_key][jid] = float((-int(prio_s) * 1_000_000) + self.seq)
            if exp_s:
                self.zsets[exp_key][jid] = float(exp_s)
            if idem_key:
                self.hashes[by_key_hash][f"any:{idem_key}"] = jid
                self.hashes[by_key_hash][f"q:{queue}:{idem_key}"] = jid
            return jid

        if script is resp_queue_store_mod._STORE_CLAIM_LUA:
            jobs_key, claimed_key, exp_key, *ready_keys = keys
            limit, worker_id, lease_until_s, now_ms_val = (
                int(args[0]),
                str(args[1]),
                int(args[2]),
                int(args[3]),
            )
            claimed: list[str] = []
            for rkey in ready_keys:
                if len(claimed) >= limit:
                    break
                ordered = sorted(self.zsets[rkey].items(), key=lambda p: (p[1], p[0]))
                for jid, _ in ordered[: limit - len(claimed)]:
                    self.zsets[rkey].pop(jid, None)
                    raw = self.hashes[jobs_key].get(jid)
                    if not raw:
                        continue
                    data = decode_json(raw.encode("utf-8"))
                    if data.get("status") == "ready":
                        data["status"] = "claimed"
                        data["worker_id"] = worker_id
                        data["lease_until_ms"] = lease_until_s
                        data["cancel_requested"] = False
                        data["updated_at_ms"] = now_ms_val
                        encoded = encode_json(data)
                        self.hashes[jobs_key][jid] = encoded
                        self.zsets[exp_key].pop(jid, None)
                        self.zsets[claimed_key][jid] = float(lease_until_s)
                        claimed.append(encoded)
            return claimed

        if script is resp_queue_store_mod._STORE_ACK_LUA:
            jobs_key, claimed_key, terminal_key, exp_key = keys
            jid, attempt, now_ms = str(args[0]), int(args[1]), int(args[2])
            raw = self.hashes[jobs_key].get(jid)
            if not raw:
                return 0
            data = decode_json(raw.encode("utf-8"))
            if data.get("status") != "claimed" or int(data["attempt"]) != attempt:
                return 0
            comp_ms = data.get("completed_at_ms")
            if comp_ms is None:
                comp_ms = now_ms
            data["status"] = "completed"
            data["lease_until_ms"] = 0
            data["cancel_requested"] = False
            data["completed_at_ms"] = comp_ms
            data["updated_at_ms"] = now_ms
            self.hashes[jobs_key][jid] = encode_json(data)
            self.zsets[claimed_key].pop(jid, None)
            self.zsets[exp_key].pop(jid, None)
            self.zsets[terminal_key][jid] = float(comp_ms)
            return 1

        if script is resp_queue_store_mod._STORE_NACK_LUA:
            jobs_key, claimed_key, sched_key, terminal_key, exp_key = keys
            jid, attempt, error_msg, delay_ms_s, now_ms, tag = (
                str(args[0]),
                int(args[1]),
                str(args[2]),
                str(args[3]),
                int(args[4]),
                str(args[5]),
            )
            raw = self.hashes[jobs_key].get(jid)
            if not raw:
                return 0
            data = decode_json(raw.encode("utf-8"))
            if data.get("status") != "claimed" or int(data["attempt"]) != attempt:
                return 0
            self.zsets[claimed_key].pop(jid, None)
            data["error"] = error_msg
            data["lease_until_ms"] = 0
            data["worker_id"] = None
            data["cancel_requested"] = False
            data["updated_at_ms"] = now_ms
            if int(data["attempt"]) >= int(data["max_attempts"]) or delay_ms_s == "":
                comp_ms = data.get("completed_at_ms") or now_ms
                data["status"] = "dead_letter"
                data["completed_at_ms"] = comp_ms
                self.zsets[exp_key].pop(jid, None)
                self.zsets[terminal_key][jid] = float(comp_ms)
            else:
                data["attempt"] = int(data["attempt"]) + 1
                data["status"] = "ready"
                delay_val = int(delay_ms_s)
                if delay_val > 0:
                    sched = now_ms + delay_val
                    data["scheduled_at_ms"] = sched
                    self.zsets[sched_key][jid] = float(sched)
                else:
                    data["scheduled_at_ms"] = None
                    prio = int(data.get("priority") or 0)
                    seq = int(data.get("seq") or 0)
                    self.zsets[f"{tag}:ready:{data['queue']}"][jid] = float((-prio * 1_000_000) + seq)
                if data.get("expires_at_ms") is not None:
                    self.zsets[exp_key][jid] = float(data["expires_at_ms"])
            self.hashes[jobs_key][jid] = encode_json(data)
            return 1

        if script is resp_queue_store_mod._STORE_CLEANUP_TERMINAL_LUA:
            jobs_key, order_key, terminal_key, exp_key, claimed_key, by_key_hash = keys
            before_ms, limit = int(args[0]), int(args[1])
            eligible = [
                jid for jid, score in sorted(self.zsets[terminal_key].items(), key=lambda p: p[1]) if score < before_ms
            ]
            if limit >= 0:
                eligible = eligible[:limit]
            for jid in eligible:
                raw = self.hashes[jobs_key].pop(jid, None)
                if raw:
                    data = decode_json(raw.encode("utf-8"))
                    headers = data.get("headers") if isinstance(data.get("headers"), dict) else {}
                    for hk in (headers.get("key"), headers.get("idempotency_key")):
                        if hk:
                            self.hashes[by_key_hash].pop(f"any:{hk}", None)
                            self.hashes[by_key_hash].pop(f"q:{data['queue']}:{hk}", None)
                self.zsets[order_key].pop(jid, None)
                self.zsets[terminal_key].pop(jid, None)
                self.zsets[exp_key].pop(jid, None)
                self.zsets[claimed_key].pop(jid, None)
            return len(eligible)

        if script is resp_queue_store_mod._STORE_RESERVE_IDENTITY_LUA:
            res_key = keys[0]
            key_name, jid, task_name, now_ms, ttl_ms = (
                str(args[0]),
                str(args[1]),
                str(args[2]),
                int(args[3]),
                int(args[4]),
            )
            existing = self._get_kv(res_key)
            if existing is not None:
                data = decode_json(existing.encode("utf-8"))
                exp = data.get("expires_at_ms")
                if exp is None or int(exp) > now_ms:
                    return existing
            expires_at_ms = now_ms + ttl_ms if ttl_ms >= 0 else None
            payload = encode_json(
                {
                    "key": key_name,
                    "job_id": jid,
                    "task_name": task_name,
                    "created_at_ms": now_ms,
                    "expires_at_ms": expires_at_ms,
                }
            )
            if ttl_ms > 0:
                self.kv[res_key] = (payload, time.time() + (ttl_ms / 1000.0))
            elif ttl_ms < 0:
                self.kv[res_key] = (payload, None)
            return None

        if script is resp_queue_store_mod._STORE_RESET_IDENTITY_LUA:
            res_key = keys[0]
            expected_job_id = str(args[0])
            existing = self._get_kv(res_key)
            if existing is None:
                return 0
            if expected_job_id:
                data = decode_json(existing.encode("utf-8"))
                if data.get("job_id") != expected_job_id:
                    return 0
            self.kv.pop(res_key, None)
            return 1

        if script is resp_queue_store_mod._STORE_EXPIRE_OVERDUE_LUA:
            jobs_key, exp_key, sched_key, terminal_key = keys
            now_ms, limit, tag = int(args[0]), int(args[1]), str(args[2])
            eligible = [
                jid for jid, score in sorted(self.zsets[exp_key].items(), key=lambda p: p[1]) if score <= now_ms
            ]
            if limit >= 0:
                eligible = eligible[:limit]
            expired = 0
            for jid in eligible:
                raw = self.hashes[jobs_key].get(jid)
                if not raw:
                    continue
                data = decode_json(raw.encode("utf-8"))
                if (
                    data.get("status") == "ready"
                    and data.get("expires_at_ms") is not None
                    and int(data["expires_at_ms"]) <= now_ms
                ):
                    comp_ms = data.get("completed_at_ms") or now_ms
                    data["status"] = "expired"
                    data["lease_until_ms"] = 0
                    data["worker_id"] = None
                    data["completed_at_ms"] = comp_ms
                    data["updated_at_ms"] = now_ms
                    self.hashes[jobs_key][jid] = encode_json(data)
                    self.zsets[f"{tag}:ready:{data['queue']}"].pop(jid, None)
                    self.zsets[sched_key].pop(jid, None)
                    self.zsets[exp_key].pop(jid, None)
                    self.zsets[terminal_key][jid] = float(comp_ms)
                    expired += 1
            return expired

        if script is resp_queue_store_mod._STORE_REPLACE_PAYLOAD_LUA:
            jobs_key = keys[0]
            jid, attempt, expected_b64, payload_b64, now_ms = (
                str(args[0]),
                int(args[1]),
                str(args[2]),
                str(args[3]),
                int(args[4]),
            )
            scope = str(args[5]) if len(args) > 5 else "unfinished"
            raw = self.hashes[jobs_key].get(jid)
            if not raw:
                return 0
            data = decode_json(raw.encode("utf-8"))
            allowed = (
                ("ready",) if scope == "unclaimed" else (("claimed",) if scope == "claimed" else ("ready", "claimed"))
            )
            if data.get("status") not in allowed or int(data["attempt"]) != attempt:
                return 0
            if data.get("payload_b64") != expected_b64:
                return 0
            data["payload_b64"] = payload_b64
            data["updated_at_ms"] = now_ms
            self.hashes[jobs_key][jid] = encode_json(data)
            return 1

        if script is resp_queue_store_mod._STORE_GET_STATISTICS_LUA:
            jobs_key = keys[0]
            queue_filter, now_ms = str(args[0]), int(args[1])
            ready_cnt = scheduled_cnt = claimed_cnt = completed_cnt = 0
            dead_letter_cnt = cancelled_cnt = expired_cnt = total_cnt = 0
            for raw in self.hashes[jobs_key].values():
                data = decode_json(raw.encode("utf-8"))
                if queue_filter and data.get("queue") != queue_filter:
                    continue
                total_cnt += 1
                st = data.get("status")
                if st == "ready":
                    sched = data.get("scheduled_at_ms")
                    if sched is not None and int(sched) > now_ms:
                        scheduled_cnt += 1
                    else:
                        ready_cnt += 1
                elif st == "scheduled":
                    scheduled_cnt += 1
                elif st == "claimed":
                    claimed_cnt += 1
                elif st == "completed":
                    completed_cnt += 1
                elif st == "dead_letter":
                    dead_letter_cnt += 1
                elif st in ("cancelled", "interrupted"):
                    cancelled_cnt += 1
                elif st == "expired":
                    expired_cnt += 1
            return [
                ready_cnt,
                scheduled_cnt,
                claimed_cnt,
                completed_cnt,
                dead_letter_cnt,
                cancelled_cnt,
                expired_cnt,
                total_cnt,
            ]

        if script is resp_queue_store_mod._STORE_ASSIGN_WORKER_LUA:
            jobs_key = keys[0]
            jid, worker_id, attempt, now_ms = str(args[0]), str(args[1]), int(args[2]), int(args[3])
            raw = self.hashes[jobs_key].get(jid)
            if not raw:
                return 0
            data = decode_json(raw.encode("utf-8"))
            if data.get("status") != "claimed" or int(data["attempt"]) != attempt:
                return 0
            data["worker_id"] = worker_id
            data["updated_at_ms"] = now_ms
            self.hashes[jobs_key][jid] = encode_json(data)
            return 1

        if script is resp_queue_store_mod._STORE_TOUCH_HEARTBEATS_LUA:
            jobs_key = keys[0]
            hb_ms, now_ms = int(args[0]), int(args[1])
            touched = 0
            for jid in args[2:]:
                raw = self.hashes[jobs_key].get(str(jid))
                if not raw:
                    continue
                data = decode_json(raw.encode("utf-8"))
                if data.get("status") == "claimed":
                    data["heartbeat_at_ms"] = hb_ms
                    data["updated_at_ms"] = now_ms
                    self.hashes[jobs_key][str(jid)] = encode_json(data)
                    touched += 1
            return touched

        if script is resp_queue_store_mod._STORE_NULL_HEARTBEATS_LUA:
            jobs_key = keys[0]
            now_ms = int(args[0])
            cleared = 0
            for jid in args[1:]:
                raw = self.hashes[jobs_key].get(str(jid))
                if not raw:
                    continue
                data = decode_json(raw.encode("utf-8"))
                if data.get("heartbeat_at_ms") is not None:
                    data["heartbeat_at_ms"] = None
                    data["updated_at_ms"] = now_ms
                    self.hashes[jobs_key][str(jid)] = encode_json(data)
                    cleared += 1
            return cleared

        if script is resp_queue_store_mod._STORE_INTERRUPT_TASK_LUA:
            jobs_key, claimed_key, sched_key, terminal_key, exp_key = keys
            jid, has_err, err_msg, now_ms, tag = (
                str(args[0]),
                str(args[1]),
                str(args[2]),
                int(args[3]),
                str(args[4]),
            )
            raw = self.hashes[jobs_key].get(jid)
            if not raw:
                return 0
            data = decode_json(raw.encode("utf-8"))
            if data.get("status") not in ("ready", "claimed"):
                return 0
            comp_ms = data.get("completed_at_ms") or now_ms
            data["status"] = "interrupted"
            data["lease_until_ms"] = 0
            data["worker_id"] = None
            data["completed_at_ms"] = comp_ms
            data["updated_at_ms"] = now_ms
            if has_err == "1":
                data["error"] = err_msg
            self.hashes[jobs_key][jid] = encode_json(data)
            self.zsets[f"{tag}:ready:{data['queue']}"].pop(jid, None)
            self.zsets[claimed_key].pop(jid, None)
            self.zsets[sched_key].pop(jid, None)
            self.zsets[exp_key].pop(jid, None)
            self.zsets[terminal_key][jid] = float(comp_ms)
            return 1

        if script is resp_queue_store_mod._STORE_CANCEL_CLAIMED_LUA:
            jobs_key, claimed_key, terminal_key, exp_key = keys
            jid, attempt, has_err, err_msg, now_ms = (
                str(args[0]),
                int(args[1]),
                str(args[2]),
                str(args[3]),
                int(args[4]),
            )
            worker_id = str(args[5]) if len(args) > 5 else ""
            raw = self.hashes[jobs_key].get(jid)
            if not raw:
                return 0
            data = decode_json(raw.encode("utf-8"))
            if data.get("status") != "claimed" or int(data["attempt"]) != attempt:
                return 0
            if worker_id and data.get("worker_id") != worker_id:
                return 0
            comp_ms = data.get("completed_at_ms") or now_ms
            data["status"] = "cancelled"
            data["lease_until_ms"] = 0
            data["worker_id"] = None
            data["cancel_requested"] = False
            data["completed_at_ms"] = comp_ms
            data["updated_at_ms"] = now_ms
            if has_err == "1":
                data["error"] = err_msg
            self.hashes[jobs_key][jid] = encode_json(data)
            self.zsets[claimed_key].pop(jid, None)
            self.zsets[exp_key].pop(jid, None)
            self.zsets[terminal_key][jid] = float(comp_ms)
            return 1

        if script is resp_queue_store_mod._STORE_ACQUIRE_LEASE_LUA:
            lease_key = keys[0]
            owner_id, ttl_ms = str(args[0]), int(args[1])
            cur = self._get_kv(lease_key)
            if cur is None or cur == owner_id:
                self.kv[lease_key] = (owner_id, time.time() + (ttl_ms / 1000.0))
                return 1
            return 0

        if script is resp_queue_store_mod._STORE_RELEASE_LEASE_LUA:
            lease_key = keys[0]
            owner_id = str(args[0])
            if self._get_kv(lease_key) == owner_id:
                self.kv.pop(lease_key, None)
                return 1
            return 0

        if script is resp_queue_store_mod._STORE_RELEASE_LUA:
            jobs_key, claimed_key, sched_key, exp_key = keys
            jid, attempt, delay_ms_s, now_ms, tag = (
                str(args[0]),
                int(args[1]),
                str(args[2]),
                int(args[3]),
                str(args[4]),
            )
            worker_id = str(args[5]) if len(args) > 5 else ""
            raw = self.hashes[jobs_key].get(jid)
            if not raw:
                return 0
            data = decode_json(raw.encode("utf-8"))
            if data.get("status") != "claimed" or int(data["attempt"]) != attempt:
                return 0
            if worker_id and data.get("worker_id") != worker_id:
                return 0
            self.zsets[claimed_key].pop(jid, None)
            data["status"] = "ready"
            data["lease_until_ms"] = 0
            data["worker_id"] = None
            data["cancel_requested"] = False
            data["updated_at_ms"] = now_ms
            delay_val = int(delay_ms_s) if delay_ms_s else 0
            if delay_val > 0:
                sched = now_ms + delay_val
                data["scheduled_at_ms"] = sched
                self.zsets[sched_key][jid] = float(sched)
            else:
                data["scheduled_at_ms"] = None
                prio = int(data.get("priority") or 0)
                seq = int(data.get("seq") or 0)
                self.zsets[f"{tag}:ready:{data['queue']}"][jid] = float((-prio * 1_000_000) + seq)
            if data.get("expires_at_ms") is not None:
                self.zsets[exp_key][jid] = float(data["expires_at_ms"])
            self.hashes[jobs_key][jid] = encode_json(data)
            return 1

        if script is resp_queue_store_mod._STORE_HEARTBEAT_LUA:
            jobs_key, claimed_key = keys
            worker_id, lease_until_ms, now_ms = str(args[0]), int(args[1]), int(args[2])
            touched = 0
            for jid in (str(a) for a in args[3:]):
                raw = self.hashes[jobs_key].get(jid)
                if not raw:
                    continue
                data = decode_json(raw.encode("utf-8"))
                if data.get("status") == "claimed" and data.get("worker_id") == worker_id:
                    data["lease_until_ms"] = lease_until_ms
                    data["updated_at_ms"] = now_ms
                    self.hashes[jobs_key][jid] = encode_json(data)
                    self.zsets[claimed_key][jid] = float(lease_until_ms)
                    touched += 1
            return touched

        if script is resp_queue_store_mod._STORE_REQUEST_CANCEL_LUA:
            jobs_key = keys[0]
            jid, now_ms = str(args[0]), int(args[1])
            raw = self.hashes[jobs_key].get(jid)
            if not raw:
                return 0
            data = decode_json(raw.encode("utf-8"))
            if data.get("status") != "claimed":
                return 0
            data["cancel_requested"] = True
            data["updated_at_ms"] = now_ms
            self.hashes[jobs_key][jid] = encode_json(data)
            return 1

        if script is resp_queue_store_mod._STORE_RENEW_CLAIMS_LUA:
            jobs_key, claimed_key = keys
            worker_id, lease_until_ms, now_ms = str(args[0]), int(args[1]), int(args[2])
            touched_ids: list[str] = []
            cancel_requested_ids: list[str] = []
            for jid in (str(a) for a in args[3:]):
                raw = self.hashes[jobs_key].get(jid)
                if not raw:
                    continue
                data = decode_json(raw.encode("utf-8"))
                if data.get("status") == "claimed" and data.get("worker_id") == worker_id:
                    data["lease_until_ms"] = lease_until_ms
                    data["updated_at_ms"] = now_ms
                    self.hashes[jobs_key][jid] = encode_json(data)
                    self.zsets[claimed_key][jid] = float(lease_until_ms)
                    touched_ids.append(jid)
                    if data.get("cancel_requested") is True:
                        cancel_requested_ids.append(jid)
            return [touched_ids, cancel_requested_ids]

        msg = "Unknown Lua script"
        raise NotImplementedError(msg)

    def close(self) -> None:
        """Mark driver closed."""
        self.closed = True


class _ValkeyInMemoryAsyncRESPDriver:
    """Async adapter over _ValkeyInMemoryRESPDriver."""

    def __init__(self) -> None:
        self._sync = _ValkeyInMemoryRESPDriver()

    async def execute_command(self, *parts: Any) -> Any:
        """Execute a simulated async RESP command."""
        return self._sync.execute_command(*parts)

    async def eval_script(
        self,
        script: str,
        keys: Sequence[str] = (),
        args: Sequence[Any] = (),
    ) -> Any:
        """Execute a simulated async Lua script."""
        return self._sync.eval_script(script, keys=keys, args=args)

    async def close(self) -> None:
        """Close the async driver."""
        self._sync.close()


@pytest.mark.parametrize(
    ("url", "expected_err"),
    [
        ("memory://", "does not support memory://"),
        ("redis://localhost:6379/0", "redis:// URLs are not supported by ValkeyQueueBackend"),
        ("rediss://localhost:6380/0", "redis:// URLs are not supported by ValkeyQueueBackend"),
        ("valkey:///0", "has no host"),
        ("unix:///", "has no socket path"),
    ],
)
def test_valkey_queue_backend_scheme_validation_and_missing_dep(
    url: str,
    expected_err: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ValkeyQueueBackend delegates to RESPStreamQueueBackend and enforces scheme/missing-dep rules."""
    assert issubclass(ValkeyQueueBackend, resp_queue_mod.RESPStreamQueueBackend)
    with pytest.raises(ImproperConfigurationError, match=expected_err):
        ValkeyQueueBackend(QueueConfig(backend_url=url))

    monkeypatch.setitem(sys.modules, "vertebra.db.adapters.valkey._native", None)
    reset_dependency_cache("vertebra.db.adapters.valkey._native")
    try:
        with pytest.raises(MissingDependencyError) as exc_info:
            ValkeyQueueBackend(QueueConfig(backend_url="valkey://127.0.0.1:6379/0"))
        assert exc_info.value.package == "vertebra-core[valkey]"
    finally:
        monkeypatch.delitem(sys.modules, "vertebra.db.adapters.valkey._native", raising=False)
        reset_dependency_cache("vertebra.db.adapters.valkey._native")


_VALKEY_QUEUE_STORE_SPECS: dict[Literal["sync", "async"], tuple[type[Any], type[Any], type[Any], type[Any]]] = {
    "sync": (SyncValkeyQueueStore, DirectSyncValkeyQueueStore, _ValkeyInMemoryRESPDriver, SyncQueueStore),
    "async": (AsyncValkeyQueueStore, DirectAsyncValkeyQueueStore, _ValkeyInMemoryAsyncRESPDriver, AsyncQueueStore),
}


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_valkey_queue_store_full_lifecycle(mode: Literal["sync", "async"]) -> None:
    """Verify Sync/AsyncValkeyQueueStore exports and full QueueStore lifecycle."""
    store_cls, direct_cls, driver_cls, protocol_cls = _VALKEY_QUEUE_STORE_SPECS[mode]
    assert store_cls is direct_cls
    assert issubclass(store_cls, resp_queue_store_mod.RESPQueueStoreBase)
    fake_driver = driver_cls()
    store = store_cls(cast("Any", fake_driver), key_prefix=f"test:{mode}:valkey")
    assert isinstance(store, protocol_cls)
    await settle(mode, store.ensure_schema())

    assert await settle(mode, store.reserve_identity("idem-v1", job_id="vj-1", task_name="job")) is None
    contender = await settle(mode, store.reserve_identity("idem-v1", job_id="vj-2", task_name="other"))
    assert isinstance(contender, QueueReservation)
    assert contender.job_id == "vj-1"
    assert await settle(mode, store.reset_identity("idem-v1", expected_job_id="wrong")) is False

    await settle(
        mode,
        store.enqueue_many(
            [
                QueueEntry(
                    job_id="vj-done",
                    queue="v-alpha",
                    task_name="t1",
                    payload=b"{}",
                    completed_at_ms=100,
                    headers={"key": "vk-done"},
                ),
                QueueEntry(
                    job_id="vj-overdue",
                    queue="v-beta",
                    task_name="t2",
                    payload=b"{}",
                    expires_at_ms=500,
                ),
                QueueEntry(
                    job_id="vj-active",
                    queue="v-beta",
                    task_name="t3",
                    payload=b"{}",
                ),
            ]
        ),
    )
    assert [e.job_id for e in await settle(mode, store.list_entries(queue=None))] == [
        "vj-done",
        "vj-overdue",
        "vj-active",
    ]
    assert await settle(mode, store.expire_overdue(now_ms=600)) == 1
    assert (await settle(mode, store.claim(["v-alpha"], limit=1, worker_id="vw-0")))[0].job_id == "vj-done"
    assert await settle(mode, store.ack("vj-done", attempt=1)) is True
    assert await settle(mode, store.cleanup_terminal(before_ms=200)) == 1
    assert await settle(mode, store.get_entry("vj-done")) is None
    assert await settle(mode, store.get_reservation("idem-v1")) == contender

    claimed = await settle(mode, store.claim(["v-beta"], limit=1, worker_id="vw-1"))
    assert len(claimed) == 1
    assert await settle(mode, store.assign_worker("vj-active", worker_id="vw-2", attempt=1)) is True
    assert await settle(mode, store.touch_heartbeats(["vj-active"], heartbeat_at_ms=777)) == 1
    assert await settle(mode, store.null_heartbeats(["vj-active"])) == 1
    assert await settle(mode, store.interrupt_task("vj-active", error="stop")) is True
    assert await settle(mode, store.reset_identity("idem-v1", expected_job_id="vj-1")) is True
    assert await settle(mode, store.acquire_lease("vcron", owner_id="vowner", ttl_seconds=10.0)) is True
    assert await settle(mode, store.release_lease("vcron", owner_id="vowner")) is True
    if mode == "async":
        await store.aclose()
        assert fake_driver._sync.closed is True
    else:
        store.close()
        assert fake_driver.closed is True


def _make_resp_store(mode: Literal["sync", "async"], key_prefix: str) -> tuple[Any, Any]:
    """Create an in-memory RESP driver and matching sync or async queue store."""
    driver: Any = _ValkeyInMemoryRESPDriver() if mode == "sync" else _ValkeyInMemoryAsyncRESPDriver()
    store_cls = resp_queue_store_mod.SyncRESPQueueStore if mode == "sync" else resp_queue_store_mod.AsyncRESPQueueStore
    return driver, store_cls(cast("Any", driver), key_prefix=key_prefix)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_resp_queue_store_metadata_roundtrip_and_legacy_default(mode: Literal["sync", "async"]) -> None:
    """Verify Sync/AsyncRESPQueueStore round-trip metadata and default missing metadata to {}."""
    driver, store = _make_resp_store(mode, f"test:{mode}:resp-meta")
    meta = {"tenant": "acme", "flags": ["fast", "retry"], "nested": {"depth": 2}}
    await settle(
        mode,
        store.enqueue(
            QueueEntry(
                job_id="meta-1",
                queue="default",
                task_name="tasks.meta",
                payload=b"{}",
                metadata=meta,
            )
        ),
    )
    await settle(
        mode,
        store.enqueue(
            QueueEntry(
                job_id="meta-empty",
                queue="default",
                task_name="tasks.empty",
                payload=b"{}",
            )
        ),
    )

    fetched = await settle(mode, store.get_entry("meta-1"))
    assert fetched is not None
    assert fetched.metadata == meta
    fetched_empty = await settle(mode, store.get_entry("meta-empty"))
    assert fetched_empty is not None
    assert fetched_empty.metadata == {}

    sync_drv = driver if isinstance(driver, _ValkeyInMemoryRESPDriver) else driver._sync
    legacy_raw = decode_json(sync_drv.hashes[store._jobs_key]["meta-empty"].encode("utf-8"))
    legacy_raw.pop("metadata", None)
    sync_drv.hashes[store._jobs_key]["meta-empty"] = encode_json(legacy_raw)
    legacy_entry = await settle(mode, store.get_entry("meta-empty"))
    assert legacy_entry is not None
    assert legacy_entry.metadata == {}

    listed = await settle(mode, store.list_entries(queue="default"))
    assert [entry.metadata for entry in listed] == [meta, {}]
    claimed = await settle(mode, store.claim(["default"], limit=2, worker_id="w-meta"))
    assert [entry.metadata for entry in claimed] == [meta, {}]


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_resp_queue_store_request_cancel_and_renew_claims(mode: Literal["sync", "async"]) -> None:
    """Verify Sync/AsyncRESPQueueStore request_cancel, renew_claims, and cancel flag clearing."""
    driver, store = _make_resp_store(mode, f"test:{mode}:resp-cancel")
    expected_proto = SyncQueueCancelRequestCapable if mode == "sync" else AsyncQueueCancelRequestCapable
    proto_target: object = store
    assert isinstance(proto_target, expected_proto)

    await settle(
        mode,
        store.enqueue(QueueEntry(job_id="rc-ready", queue="q-ready", task_name="t.ready", payload=b"{}")),
    )
    await settle(
        mode,
        store.enqueue(QueueEntry(job_id="rc-cancel", queue="q-w1", task_name="t.cancel", payload=b"{}")),
    )
    await settle(
        mode,
        store.enqueue(QueueEntry(job_id="rc-keep", queue="q-w1", task_name="t.keep", payload=b"{}")),
    )
    await settle(
        mode,
        store.enqueue(QueueEntry(job_id="rc-other", queue="q-w2", task_name="t.other", payload=b"{}")),
    )

    assert await settle(mode, store.request_cancel("rc-ready")) is False
    assert await settle(mode, store.request_cancel("missing")) is False
    assert await settle(mode, store.renew_claims([], worker_id="w-1", lease_seconds=30.0)) == QueueHeartbeatResult()

    assert len(await settle(mode, store.claim(["q-w1"], limit=2, worker_id="w-1"))) == 2
    assert len(await settle(mode, store.claim(["q-w2"], limit=1, worker_id="w-2"))) == 1
    assert await settle(mode, store.request_cancel("rc-cancel")) is True

    renewed = await settle(
        mode,
        store.renew_claims(["rc-cancel", "rc-keep", "rc-other", "missing"], worker_id="w-1", lease_seconds=60.0),
    )
    assert renewed == QueueHeartbeatResult(
        touched_job_ids=frozenset({"rc-cancel", "rc-keep"}),
        missed_job_ids=frozenset({"rc-other", "missing"}),
        cancel_requested_job_ids=frozenset({"rc-cancel"}),
    )
    assert await settle(mode, store.heartbeat(["rc-cancel", "rc-keep"], worker_id="w-1", lease_seconds=60.0)) == 2

    assert await settle(mode, store.release("rc-cancel", attempt=1, worker_id="w-1")) is True
    assert len(await settle(mode, store.claim(["q-w1"], limit=1, worker_id="w-1"))) == 1
    reclaimed_res = await settle(mode, store.renew_claims(["rc-cancel"], worker_id="w-1", lease_seconds=60.0))
    assert reclaimed_res.cancel_requested_job_ids == frozenset()

    assert await settle(mode, store.request_cancel("rc-cancel")) is True
    assert (
        await settle(mode, store.nack("rc-cancel", attempt=1, error="retry", retry_delay_s=0.0, worker_id="w-1"))
        is True
    )
    assert len(await settle(mode, store.claim(["q-w1"], limit=1, worker_id="w-1"))) == 1
    retried_res = await settle(mode, store.renew_claims(["rc-cancel"], worker_id="w-1", lease_seconds=60.0))
    assert retried_res.cancel_requested_job_ids == frozenset()

    assert await settle(mode, store.request_cancel("rc-keep")) is True
    assert await settle(mode, store.ack("rc-keep", attempt=1, worker_id="w-1")) is True
    assert await settle(mode, store.request_cancel("rc-keep")) is False
    sync_drv = driver if isinstance(driver, _ValkeyInMemoryRESPDriver) else driver._sync
    acked_record = decode_json(sync_drv.hashes[store._jobs_key]["rc-keep"].encode("utf-8"))
    assert acked_record["cancel_requested"] is False

    assert (
        await settle(mode, store.cancel_claimed("rc-other", attempt=1, worker_id="w-1", error="wrong-owner")) is False
    )
    assert (
        await settle(mode, store.cancel_claimed("rc-other", attempt=2, worker_id="w-2", error="wrong-attempt")) is False
    )
    assert await settle(mode, store.cancel_claimed("rc-other", attempt=1, worker_id="w-2", error="cancelled")) is True
    cancelled_record = decode_json(sync_drv.hashes[store._jobs_key]["rc-other"].encode("utf-8"))
    assert cancelled_record["status"] == "cancelled"
    assert cancelled_record["worker_id"] is None
    assert cancelled_record["error"] == "cancelled"


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_resp_queue_replace_payload_statistics_and_ready_only_expire(
    mode: Literal["sync", "async"],
) -> None:
    """Verify RESP queue stores support replace_payload CAS, get_statistics, and ready-only expire_overdue."""
    driver: Any = _ValkeyInMemoryRESPDriver() if mode == "sync" else _ValkeyInMemoryAsyncRESPDriver()
    store: Any = (
        SyncValkeyQueueStore(driver, key_prefix="vtb:stats")
        if mode == "sync"
        else AsyncValkeyQueueStore(driver, key_prefix="vtb:stats")
    )
    payload_proto = SyncQueuePayloadCapable if mode == "sync" else AsyncQueuePayloadCapable
    assert isinstance(cast("object", store), payload_proto)

    now_ms = int(time.time() * 1000)
    await settle(mode, store.enqueue(QueueEntry(job_id="r-ready", queue="q1", task_name="t", payload=b"v1")))
    await settle(
        mode,
        store.enqueue(
            QueueEntry(job_id="r-sched", queue="q1", task_name="t", payload=b"s1", scheduled_at_ms=now_ms + 60_000)
        ),
    )
    await settle(
        mode,
        store.enqueue(
            QueueEntry(job_id="r-exp", queue="q1", task_name="t", payload=b"e1", expires_at_ms=now_ms - 1000)
        ),
    )
    await settle(
        mode,
        store.enqueue(
            QueueEntry(job_id="r-claimed", queue="q2", task_name="t", payload=b"c1", expires_at_ms=now_ms - 1000)
        ),
    )
    await settle(mode, store.enqueue(QueueEntry(job_id="r-done", queue="q2", task_name="t", payload=b"d1")))

    claimed = await settle(mode, store.claim(["q2"], limit=2, worker_id="w-1", lease_seconds=30.0))
    assert {c.job_id for c in claimed} == {"r-claimed", "r-done"}
    assert await settle(mode, store.ack("r-done", attempt=1, worker_id="w-1")) is True

    assert await settle(mode, store.replace_payload("r-ready", attempt=1, expected=b"bad", payload=b"v2")) is False
    assert await settle(mode, store.replace_payload("r-ready", attempt=2, expected=b"v1", payload=b"v2")) is False
    assert await settle(mode, store.replace_payload("r-done", attempt=1, expected=b"d1", payload=b"d2")) is False
    assert await settle(mode, store.replace_payload("r-ready", attempt=1, expected=b"v1", payload=b"v2")) is True
    assert (await settle(mode, store.get_entry("r-ready"))).payload == b"v2"
    assert await settle(mode, store.replace_payload("r-claimed", attempt=1, expected=b"c1", payload=b"c2")) is True
    assert (await settle(mode, store.get_entry("r-claimed"))).payload == b"c2"

    assert await settle(mode, store.expire_overdue(now_ms=now_ms)) == 1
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


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_resp_queue_claim_removes_expires_key_and_release_restores_it(mode: Literal["sync", "async"]) -> None:
    """Claimed jobs leave expires_key so they cannot starve expire_overdue(limit=1), and release/nack restores them."""
    store: Any = (
        SyncValkeyQueueStore(cast("Any", _ValkeyInMemoryRESPDriver()), key_prefix="exp-starve")
        if mode == "sync"
        else AsyncValkeyQueueStore(cast("Any", _ValkeyInMemoryAsyncRESPDriver()), key_prefix="exp-starve")
    )
    now_ms = int(time.time() * 1000)
    await settle(
        mode,
        store.enqueue(
            QueueEntry(
                job_id="claimed-earlier",
                queue="q1",
                task_name="t",
                payload=b"1",
                expires_at_ms=now_ms - 5_000,
                max_attempts=3,
            )
        ),
    )
    await settle(
        mode,
        store.enqueue(
            QueueEntry(
                job_id="ready-later",
                queue="q1",
                task_name="t",
                payload=b"2",
                expires_at_ms=now_ms - 1_000,
                max_attempts=3,
            )
        ),
    )
    claimed = await settle(mode, store.claim(["q1"], limit=1, worker_id="w-1", lease_seconds=30.0))
    assert [c.job_id for c in claimed] == ["claimed-earlier"]

    assert await settle(mode, store.expire_overdue(now_ms=now_ms, limit=1)) == 1
    assert [e.job_id for e in await settle(mode, store.list_entries(queue="q1", status="expired"))] == ["ready-later"]
    assert [e.job_id for e in await settle(mode, store.list_entries(queue="q1", status="claimed"))] == [
        "claimed-earlier"
    ]

    assert await settle(mode, store.release("claimed-earlier", attempt=1, worker_id="w-1")) is True
    assert await settle(mode, store.expire_overdue(now_ms=now_ms, limit=1)) == 1
    assert [e.job_id for e in await settle(mode, store.list_entries(queue="q1", status="expired"))] == [
        "claimed-earlier",
        "ready-later",
    ]
