"""Shared RESP3 durable queue store base implementations and Lua scripts."""

import base64
import time
import uuid
from typing import TYPE_CHECKING, Any, Final, Literal

from vertebra.db.driver.capabilities import (
    AsyncNotificationSource,
    AsyncQueueCancelRequestCapable,
    AsyncQueuePayloadCapable,
    AsyncQueueStore,
    QueueEntry,
    QueueHeartbeatResult,
    QueueReservation,
    SyncNotificationSource,
    SyncQueueCancelRequestCapable,
    SyncQueuePayloadCapable,
    SyncQueueStore,
)
from vertebra.db.driver.sql_queue import (
    build_renewal_result,
    compute_next_due_delay,
    normalize_job_ids,
    parse_headers,
    parse_metadata,
)
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

__all__ = (
    "AsyncRESPQueueStore",
    "RESPQueueStoreBase",
    "SyncRESPQueueStore",
)

_LIST_CHUNK_SIZE: Final[int] = 500
_REAP_CHUNK_SIZE: Final[int] = 500

_STORE_ENQUEUE_LUA: Final[str] = """
local jobs_key = KEYS[1]
local order_key = KEYS[2]
local seq_key = KEYS[3]
local scheduled_key = KEYS[4]
local expires_key = KEYS[5]
local by_key_hash = KEYS[6]
local ready_key = KEYS[7]
local job_id = ARGV[1]
local queue = ARGV[2]
local record_json = ARGV[3]
local now_ms = tonumber(ARGV[4])
local scheduled_at_ms = ARGV[5]
local priority = tonumber(ARGV[6])
local expires_at_ms = ARGV[7]
local idem_key = ARGV[8]
local seq = redis.call('INCR', seq_key)
local data = cjson.decode(record_json)
local stats_key = string.sub(jobs_key, 1, -5) .. 'stats'
data.seq = seq
redis.call('HSET', jobs_key, job_id, cjson.encode(data))
redis.call('ZADD', order_key, seq, job_id)
if scheduled_at_ms ~= '' and tonumber(scheduled_at_ms) > now_ms then
    redis.call('ZADD', scheduled_key, tonumber(scheduled_at_ms), job_id)
    redis.call('HINCRBY', stats_key, 'q:' .. queue .. ':scheduled', 1)
else
    local score = (-priority * 1000000) + seq
    redis.call('ZADD', ready_key, score, job_id)
    redis.call('HINCRBY', stats_key, 'q:' .. queue .. ':ready', 1)
end
if expires_at_ms ~= '' then
    redis.call('ZADD', expires_key, tonumber(expires_at_ms), job_id)
end
if idem_key ~= '' then
    redis.call('HSET', by_key_hash, 'any:' .. idem_key, job_id)
    redis.call('HSET', by_key_hash, 'q:' .. queue .. ':' .. idem_key, job_id)
end
return job_id
"""

_STORE_CLAIM_LUA: Final[str] = """
local jobs_key = KEYS[1]
local claimed_key = KEYS[2]
local expires_key = KEYS[3]
local limit = tonumber(ARGV[1])
local worker_id = ARGV[2]
local lease_until_ms = tonumber(ARGV[3])
local now_ms = tonumber(ARGV[4])
local stats_key = string.sub(jobs_key, 1, -5) .. 'stats'
local claimed = {}
for i = 4, #KEYS do
    local remaining = limit - #claimed
    if remaining <= 0 then
        break
    end
    local ready_key = KEYS[i]
    local candidates = redis.call('ZRANGE', ready_key, 0, remaining - 1)
    for _, job_id in ipairs(candidates) do
        redis.call('ZREM', ready_key, job_id)
        local raw = redis.call('HGET', jobs_key, job_id)
        if raw then
            local data = cjson.decode(raw)
            if data.status == 'ready' then
                data.status = 'claimed'
                data.worker_id = worker_id
                data.lease_until_ms = lease_until_ms
                data.cancel_requested = false
                data.updated_at_ms = now_ms
                local updated = cjson.encode(data)
                redis.call('HSET', jobs_key, job_id, updated)
                redis.call('ZREM', expires_key, job_id)
                redis.call('ZADD', claimed_key, lease_until_ms, job_id)
                local qprefix = 'q:' .. data.queue .. ':'
                if redis.call('HINCRBY', stats_key, qprefix .. 'ready', -1) <= 0 then
                    redis.call('HDEL', stats_key, qprefix .. 'ready')
                end
                redis.call('HINCRBY', stats_key, qprefix .. 'claimed', 1)
                table.insert(claimed, updated)
            end
        end
    end
end
return claimed
"""

_STORE_ACK_LUA: Final[str] = """
local jobs_key = KEYS[1]
local claimed_key = KEYS[2]
local terminal_key = KEYS[3]
local expires_key = KEYS[4]
local job_id = ARGV[1]
local attempt = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])
local worker_id = ARGV[4]
local raw = redis.call('HGET', jobs_key, job_id)
if not raw then
    return 0
end
local data = cjson.decode(raw)
if data.status ~= 'claimed' or tonumber(data.attempt) ~= attempt then
    return 0
end
if worker_id ~= nil and worker_id ~= '' and data.worker_id ~= worker_id then
    return 0
end
local comp_ms = data.completed_at_ms
if comp_ms == nil or comp_ms == cjson.null then
    comp_ms = now_ms
end
data.status = 'completed'
data.lease_until_ms = 0
data.cancel_requested = false
data.completed_at_ms = comp_ms
data.updated_at_ms = now_ms
redis.call('HSET', jobs_key, job_id, cjson.encode(data))
redis.call('ZREM', claimed_key, job_id)
redis.call('ZREM', expires_key, job_id)
redis.call('ZADD', terminal_key, tonumber(comp_ms), job_id)
local stats_key = string.sub(jobs_key, 1, -5) .. 'stats'
local qprefix = 'q:' .. data.queue .. ':'
if redis.call('HINCRBY', stats_key, qprefix .. 'claimed', -1) <= 0 then
    redis.call('HDEL', stats_key, qprefix .. 'claimed')
end
redis.call('HINCRBY', stats_key, qprefix .. 'completed', 1)
return 1
"""

_STORE_NACK_LUA: Final[str] = """
local jobs_key = KEYS[1]
local claimed_key = KEYS[2]
local scheduled_key = KEYS[3]
local terminal_key = KEYS[4]
local expires_key = KEYS[5]
local job_id = ARGV[1]
local attempt = tonumber(ARGV[2])
local error_msg = ARGV[3]
local retry_delay_ms = ARGV[4]
local now_ms = tonumber(ARGV[5])
local tag_prefix = ARGV[6]
local worker_id = ARGV[7]
local raw = redis.call('HGET', jobs_key, job_id)
if not raw then
    return 0
end
local data = cjson.decode(raw)
if data.status ~= 'claimed' or tonumber(data.attempt) ~= attempt then
    return 0
end
if worker_id ~= nil and worker_id ~= '' and data.worker_id ~= worker_id then
    return 0
end
redis.call('ZREM', claimed_key, job_id)
data.error = error_msg
data.lease_until_ms = 0
data.worker_id = cjson.null
data.cancel_requested = false
data.updated_at_ms = now_ms
local stats_key = string.sub(jobs_key, 1, -5) .. 'stats'
local qprefix = 'q:' .. data.queue .. ':'
if redis.call('HINCRBY', stats_key, qprefix .. 'claimed', -1) <= 0 then
    redis.call('HDEL', stats_key, qprefix .. 'claimed')
end
if tonumber(data.attempt) >= tonumber(data.max_attempts) or retry_delay_ms == '' then
    local comp_ms = data.completed_at_ms
    if comp_ms == nil or comp_ms == cjson.null then
        comp_ms = now_ms
    end
    data.status = 'dead_letter'
    data.completed_at_ms = comp_ms
    redis.call('ZREM', expires_key, job_id)
    redis.call('ZADD', terminal_key, tonumber(comp_ms), job_id)
    redis.call('HINCRBY', stats_key, qprefix .. 'dead_letter', 1)
else
    data.attempt = tonumber(data.attempt) + 1
    data.status = 'ready'
    local delay_val = tonumber(retry_delay_ms)
    if delay_val and delay_val > 0 then
        local sched = now_ms + delay_val
        data.scheduled_at_ms = sched
        redis.call('ZADD', scheduled_key, sched, job_id)
        redis.call('HINCRBY', stats_key, qprefix .. 'scheduled', 1)
    else
        data.scheduled_at_ms = cjson.null
        local prio = tonumber(data.priority or 0)
        local seq = tonumber(data.seq or 0)
        local ready_key = tag_prefix .. ':ready:' .. data.queue
        redis.call('ZADD', ready_key, (-prio * 1000000) + seq, job_id)
        redis.call('HINCRBY', stats_key, qprefix .. 'ready', 1)
    end
    if data.expires_at_ms ~= nil and data.expires_at_ms ~= cjson.null then
        redis.call('ZADD', expires_key, tonumber(data.expires_at_ms), job_id)
    end
end
redis.call('HSET', jobs_key, job_id, cjson.encode(data))
return 1
"""

_STORE_RELEASE_LUA: Final[str] = """
local jobs_key = KEYS[1]
local claimed_key = KEYS[2]
local scheduled_key = KEYS[3]
local expires_key = KEYS[4]
local job_id = ARGV[1]
local attempt = tonumber(ARGV[2])
local delay_ms = ARGV[3]
local now_ms = tonumber(ARGV[4])
local tag_prefix = ARGV[5]
local worker_id = ARGV[6]
local raw = redis.call('HGET', jobs_key, job_id)
if not raw then
    return 0
end
local data = cjson.decode(raw)
if data.status ~= 'claimed' or tonumber(data.attempt) ~= attempt then
    return 0
end
if worker_id ~= nil and worker_id ~= '' and data.worker_id ~= worker_id then
    return 0
end
redis.call('ZREM', claimed_key, job_id)
data.status = 'ready'
data.lease_until_ms = 0
data.worker_id = cjson.null
data.cancel_requested = false
data.updated_at_ms = now_ms
local stats_key = string.sub(jobs_key, 1, -5) .. 'stats'
local qprefix = 'q:' .. data.queue .. ':'
if redis.call('HINCRBY', stats_key, qprefix .. 'claimed', -1) <= 0 then
    redis.call('HDEL', stats_key, qprefix .. 'claimed')
end
local delay_val = tonumber(delay_ms)
if delay_val and delay_val > 0 then
    local sched = now_ms + delay_val
    data.scheduled_at_ms = sched
    redis.call('ZADD', scheduled_key, sched, job_id)
    redis.call('HINCRBY', stats_key, qprefix .. 'scheduled', 1)
else
    data.scheduled_at_ms = cjson.null
    local prio = tonumber(data.priority or 0)
    local seq = tonumber(data.seq or 0)
    local ready_key = tag_prefix .. ':ready:' .. data.queue
    redis.call('ZADD', ready_key, (-prio * 1000000) + seq, job_id)
    redis.call('HINCRBY', stats_key, qprefix .. 'ready', 1)
end
if data.expires_at_ms ~= nil and data.expires_at_ms ~= cjson.null then
    redis.call('ZADD', expires_key, tonumber(data.expires_at_ms), job_id)
end
redis.call('HSET', jobs_key, job_id, cjson.encode(data))
return 1
"""

_STORE_HEARTBEAT_LUA: Final[str] = """
local jobs_key = KEYS[1]
local claimed_key = KEYS[2]
local worker_id = ARGV[1]
local lease_until_ms = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])
local touched = 0
for i = 4, #ARGV do
    local job_id = ARGV[i]
    local raw = redis.call('HGET', jobs_key, job_id)
    if raw then
        local data = cjson.decode(raw)
        if data.status == 'claimed' and data.worker_id == worker_id then
            data.lease_until_ms = lease_until_ms
            data.updated_at_ms = now_ms
            redis.call('HSET', jobs_key, job_id, cjson.encode(data))
            redis.call('ZADD', claimed_key, lease_until_ms, job_id)
            touched = touched + 1
        end
    end
end
return touched
"""

_STORE_REQUEST_CANCEL_LUA: Final[str] = """
local jobs_key = KEYS[1]
local job_id = ARGV[1]
local now_ms = tonumber(ARGV[2])
local raw = redis.call('HGET', jobs_key, job_id)
if not raw then
    return 0
end
local data = cjson.decode(raw)
if data.status ~= 'claimed' then
    return 0
end
data.cancel_requested = true
data.updated_at_ms = now_ms
redis.call('HSET', jobs_key, job_id, cjson.encode(data))
return 1
"""

_STORE_RENEW_CLAIMS_LUA: Final[str] = """
local jobs_key = KEYS[1]
local claimed_key = KEYS[2]
local worker_id = ARGV[1]
local lease_until_ms = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])
local touched_ids = {}
local cancel_requested_ids = {}
for i = 4, #ARGV do
    local job_id = ARGV[i]
    local raw = redis.call('HGET', jobs_key, job_id)
    if raw then
        local data = cjson.decode(raw)
        if data.status == 'claimed' and data.worker_id == worker_id then
            data.lease_until_ms = lease_until_ms
            data.updated_at_ms = now_ms
            redis.call('HSET', jobs_key, job_id, cjson.encode(data))
            redis.call('ZADD', claimed_key, lease_until_ms, job_id)
            table.insert(touched_ids, job_id)
            if data.cancel_requested == true then
                table.insert(cancel_requested_ids, job_id)
            end
        end
    end
end
return {touched_ids, cancel_requested_ids}
"""

_STORE_REAP_STALE_LUA: Final[str] = """
local jobs_key = KEYS[1]
local claimed_key = KEYS[2]
local terminal_key = KEYS[3]
local expires_key = KEYS[4]
local now_ms = tonumber(ARGV[1])
local tag_prefix = ARGV[2]
local limit = tonumber(ARGV[3]) or 500
local stats_key = string.sub(jobs_key, 1, -5) .. 'stats'
local stale = redis.call('ZRANGEBYSCORE', claimed_key, '-inf', now_ms, 'LIMIT', 0, limit)
local reaped = 0
for _, job_id in ipairs(stale) do
    redis.call('ZREM', claimed_key, job_id)
    local raw = redis.call('HGET', jobs_key, job_id)
    if raw then
        local data = cjson.decode(raw)
        if data.status == 'claimed' then
            local qprefix = 'q:' .. data.queue .. ':'
            if redis.call('HINCRBY', stats_key, qprefix .. 'claimed', -1) <= 0 then
                redis.call('HDEL', stats_key, qprefix .. 'claimed')
            end
            data.worker_id = cjson.null
            data.lease_until_ms = 0
            data.cancel_requested = false
            data.updated_at_ms = now_ms
            if tonumber(data.attempt) >= tonumber(data.max_attempts) then
                local comp_ms = data.completed_at_ms
                if comp_ms == nil or comp_ms == cjson.null then
                    comp_ms = now_ms
                end
                data.status = 'dead_letter'
                data.completed_at_ms = comp_ms
                if data.error == nil or data.error == cjson.null then
                    data.error = 'Visibility lease expired'
                end
                redis.call('ZREM', expires_key, job_id)
                redis.call('ZADD', terminal_key, tonumber(comp_ms), job_id)
                redis.call('HINCRBY', stats_key, qprefix .. 'dead_letter', 1)
            else
                data.status = 'ready'
                data.attempt = tonumber(data.attempt) + 1
                local prio = tonumber(data.priority or 0)
                local seq = tonumber(data.seq or 0)
                local ready_key = tag_prefix .. ':ready:' .. data.queue
                redis.call('ZADD', ready_key, (-prio * 1000000) + seq, job_id)
                if data.expires_at_ms ~= nil and data.expires_at_ms ~= cjson.null then
                    redis.call('ZADD', expires_key, tonumber(data.expires_at_ms), job_id)
                end
                redis.call('HINCRBY', stats_key, qprefix .. 'ready', 1)
            end
            redis.call('HSET', jobs_key, job_id, cjson.encode(data))
            reaped = reaped + 1
        end
    end
end
return reaped
"""

_STORE_PROMOTE_SCHEDULED_LUA: Final[str] = """
local jobs_key = KEYS[1]
local scheduled_key = KEYS[2]
local now_ms = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local tag_prefix = ARGV[3]
local stats_key = string.sub(jobs_key, 1, -5) .. 'stats'
local items = redis.call('ZRANGEBYSCORE', scheduled_key, '-inf', now_ms, 'LIMIT', 0, limit)
local promoted = 0
for _, job_id in ipairs(items) do
    redis.call('ZREM', scheduled_key, job_id)
    local raw = redis.call('HGET', jobs_key, job_id)
    if raw then
        local data = cjson.decode(raw)
        if data.status == 'ready' then
            data.scheduled_at_ms = cjson.null
            data.updated_at_ms = now_ms
            local prio = tonumber(data.priority or 0)
            local seq = tonumber(data.seq or 0)
            local ready_key = tag_prefix .. ':ready:' .. data.queue
            redis.call('ZADD', ready_key, (-prio * 1000000) + seq, job_id)
            redis.call('HSET', jobs_key, job_id, cjson.encode(data))
            local qprefix = 'q:' .. data.queue .. ':'
            if redis.call('HINCRBY', stats_key, qprefix .. 'scheduled', -1) <= 0 then
                redis.call('HDEL', stats_key, qprefix .. 'scheduled')
            end
            redis.call('HINCRBY', stats_key, qprefix .. 'ready', 1)
            promoted = promoted + 1
        end
    end
end
return promoted
"""

_STORE_CANCEL_LUA: Final[str] = """
local jobs_key = KEYS[1]
local scheduled_key = KEYS[2]
local terminal_key = KEYS[3]
local expires_key = KEYS[4]
local job_id = ARGV[1]
local now_ms = tonumber(ARGV[2])
local tag_prefix = ARGV[3]
local raw = redis.call('HGET', jobs_key, job_id)
if not raw then
    return 0
end
local data = cjson.decode(raw)
if data.status ~= 'ready' then
    return 0
end
local comp_ms = data.completed_at_ms
if comp_ms == nil or comp_ms == cjson.null then
    comp_ms = now_ms
end
data.status = 'cancelled'
data.lease_until_ms = 0
data.completed_at_ms = comp_ms
data.updated_at_ms = now_ms
redis.call('HSET', jobs_key, job_id, cjson.encode(data))
redis.call('ZREM', tag_prefix .. ':ready:' .. data.queue, job_id)
local was_sched = redis.call('ZREM', scheduled_key, job_id)
redis.call('ZREM', expires_key, job_id)
redis.call('ZADD', terminal_key, tonumber(comp_ms), job_id)
local stats_key = string.sub(jobs_key, 1, -5) .. 'stats'
local qprefix = 'q:' .. data.queue .. ':'
local from_bucket = was_sched == 1 and 'scheduled' or 'ready'
if redis.call('HINCRBY', stats_key, qprefix .. from_bucket, -1) <= 0 then
    redis.call('HDEL', stats_key, qprefix .. from_bucket)
end
redis.call('HINCRBY', stats_key, qprefix .. 'cancelled', 1)
return 1
"""

_STORE_CANCEL_CLAIMED_LUA: Final[str] = """
local jobs_key = KEYS[1]
local claimed_key = KEYS[2]
local terminal_key = KEYS[3]
local expires_key = KEYS[4]
local job_id = ARGV[1]
local attempt = tonumber(ARGV[2])
local has_error = ARGV[3]
local error_msg = ARGV[4]
local now_ms = tonumber(ARGV[5])
local worker_id = ARGV[6]
local raw = redis.call('HGET', jobs_key, job_id)
if not raw then
    return 0
end
local data = cjson.decode(raw)
if data.status ~= 'claimed' or tonumber(data.attempt) ~= attempt then
    return 0
end
if worker_id ~= nil and worker_id ~= '' and data.worker_id ~= worker_id then
    return 0
end
local comp_ms = data.completed_at_ms
if comp_ms == nil or comp_ms == cjson.null then
    comp_ms = now_ms
end
data.status = 'cancelled'
data.lease_until_ms = 0
data.worker_id = cjson.null
data.cancel_requested = false
data.completed_at_ms = comp_ms
data.updated_at_ms = now_ms
if has_error == '1' then
    data.error = error_msg
end
redis.call('HSET', jobs_key, job_id, cjson.encode(data))
redis.call('ZREM', claimed_key, job_id)
redis.call('ZREM', expires_key, job_id)
redis.call('ZADD', terminal_key, tonumber(comp_ms), job_id)
local stats_key = string.sub(jobs_key, 1, -5) .. 'stats'
local qprefix = 'q:' .. data.queue .. ':'
if redis.call('HINCRBY', stats_key, qprefix .. 'claimed', -1) <= 0 then
    redis.call('HDEL', stats_key, qprefix .. 'claimed')
end
redis.call('HINCRBY', stats_key, qprefix .. 'cancelled', 1)
return 1
"""

_STORE_CLEANUP_TERMINAL_LUA: Final[str] = """
local jobs_key = KEYS[1]
local order_key = KEYS[2]
local terminal_key = KEYS[3]
local expires_key = KEYS[4]
local claimed_key = KEYS[5]
local by_key_hash = KEYS[6]
local before_ms = ARGV[1]
local limit = tonumber(ARGV[2])
local items
if limit >= 0 then
    items = redis.call('ZRANGEBYSCORE', terminal_key, '-inf', '(' .. before_ms, 'LIMIT', 0, limit)
else
    items = redis.call('ZRANGEBYSCORE', terminal_key, '-inf', '(' .. before_ms)
end
local deleted = 0
local stats_key = string.sub(jobs_key, 1, -5) .. 'stats'
for _, job_id in ipairs(items) do
    local raw = redis.call('HGET', jobs_key, job_id)
    if raw then
        local data = cjson.decode(raw)
        local bucket = data.status
        if bucket == 'interrupted' then
            bucket = 'cancelled'
        end
        if bucket then
            local stat_field = 'q:' .. data.queue .. ':' .. bucket
            if redis.call('HINCRBY', stats_key, stat_field, -1) <= 0 then
                redis.call('HDEL', stats_key, stat_field)
            end
        end
        if type(data.headers) == 'table' then
            local k1 = data.headers.key
            local k2 = data.headers.idempotency_key
            if k1 and k1 ~= '' then
                if redis.call('HGET', by_key_hash, 'any:' .. k1) == job_id then
                    redis.call('HDEL', by_key_hash, 'any:' .. k1)
                end
                if redis.call('HGET', by_key_hash, 'q:' .. data.queue .. ':' .. k1) == job_id then
                    redis.call('HDEL', by_key_hash, 'q:' .. data.queue .. ':' .. k1)
                end
            end
            if k2 and k2 ~= '' then
                if redis.call('HGET', by_key_hash, 'any:' .. k2) == job_id then
                    redis.call('HDEL', by_key_hash, 'any:' .. k2)
                end
                if redis.call('HGET', by_key_hash, 'q:' .. data.queue .. ':' .. k2) == job_id then
                    redis.call('HDEL', by_key_hash, 'q:' .. data.queue .. ':' .. k2)
                end
            end
        end
    end
    redis.call('HDEL', jobs_key, job_id)
    redis.call('ZREM', order_key, job_id)
    redis.call('ZREM', terminal_key, job_id)
    redis.call('ZREM', expires_key, job_id)
    redis.call('ZREM', claimed_key, job_id)
    deleted = deleted + 1
end
return deleted
"""

_STORE_RESERVE_IDENTITY_LUA: Final[str] = """
local res_key = KEYS[1]
local key_name = ARGV[1]
local job_id = ARGV[2]
local task_name = ARGV[3]
local now_ms = tonumber(ARGV[4])
local ttl_ms = tonumber(ARGV[5])
local existing = redis.call('GET', res_key)
if existing then
    local ok, data = pcall(cjson.decode, existing)
    if ok and data then
        local exp = data.expires_at_ms
        if exp == nil or exp == cjson.null or tonumber(exp) > now_ms then
            return existing
        end
    end
end
local expires_at_ms = cjson.null
if ttl_ms >= 0 then
    expires_at_ms = now_ms + ttl_ms
end
local payload = cjson.encode({
    key = key_name,
    job_id = job_id,
    task_name = task_name,
    created_at_ms = now_ms,
    expires_at_ms = expires_at_ms
})
if ttl_ms > 0 then
    redis.call('SET', res_key, payload, 'PX', ttl_ms)
elseif ttl_ms < 0 then
    redis.call('SET', res_key, payload)
end
return nil
"""

_STORE_RESET_IDENTITY_LUA: Final[str] = """
local res_key = KEYS[1]
local expected_job_id = ARGV[1]
local existing = redis.call('GET', res_key)
if not existing then
    return 0
end
if expected_job_id ~= '' then
    local ok, data = pcall(cjson.decode, existing)
    if not ok or not data or data.job_id ~= expected_job_id then
        return 0
    end
end
redis.call('DEL', res_key)
return 1
"""

_STORE_ASSIGN_WORKER_LUA: Final[str] = """
local jobs_key = KEYS[1]
local job_id = ARGV[1]
local worker_id = ARGV[2]
local attempt = tonumber(ARGV[3])
local now_ms = tonumber(ARGV[4])
local raw = redis.call('HGET', jobs_key, job_id)
if not raw then
    return 0
end
local data = cjson.decode(raw)
if data.status ~= 'claimed' or tonumber(data.attempt) ~= attempt then
    return 0
end
data.worker_id = worker_id
data.updated_at_ms = now_ms
redis.call('HSET', jobs_key, job_id, cjson.encode(data))
return 1
"""

_STORE_TOUCH_HEARTBEATS_LUA: Final[str] = """
local jobs_key = KEYS[1]
local heartbeat_at_ms = tonumber(ARGV[1])
local now_ms = tonumber(ARGV[2])
local touched = 0
for i = 3, #ARGV do
    local raw = redis.call('HGET', jobs_key, ARGV[i])
    if raw then
        local data = cjson.decode(raw)
        if data.status == 'claimed' then
            data.heartbeat_at_ms = heartbeat_at_ms
            data.updated_at_ms = now_ms
            redis.call('HSET', jobs_key, ARGV[i], cjson.encode(data))
            touched = touched + 1
        end
    end
end
return touched
"""

_STORE_NULL_HEARTBEATS_LUA: Final[str] = """
local jobs_key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local cleared = 0
for i = 2, #ARGV do
    local raw = redis.call('HGET', jobs_key, ARGV[i])
    if raw then
        local data = cjson.decode(raw)
        if data.heartbeat_at_ms ~= nil and data.heartbeat_at_ms ~= cjson.null then
            data.heartbeat_at_ms = cjson.null
            data.updated_at_ms = now_ms
            redis.call('HSET', jobs_key, ARGV[i], cjson.encode(data))
            cleared = cleared + 1
        end
    end
end
return cleared
"""

_STORE_INTERRUPT_TASK_LUA: Final[str] = """
local jobs_key = KEYS[1]
local claimed_key = KEYS[2]
local scheduled_key = KEYS[3]
local terminal_key = KEYS[4]
local expires_key = KEYS[5]
local job_id = ARGV[1]
local has_error = ARGV[2]
local error_msg = ARGV[3]
local now_ms = tonumber(ARGV[4])
local tag_prefix = ARGV[5]
local raw = redis.call('HGET', jobs_key, job_id)
if not raw then
    return 0
end
local data = cjson.decode(raw)
if data.status ~= 'ready' and data.status ~= 'claimed' then
    return 0
end
local prev_status = data.status
local comp_ms = data.completed_at_ms
if comp_ms == nil or comp_ms == cjson.null then
    comp_ms = now_ms
end
data.status = 'interrupted'
data.lease_until_ms = 0
data.worker_id = cjson.null
data.completed_at_ms = comp_ms
data.updated_at_ms = now_ms
if has_error == '1' then
    data.error = error_msg
end
redis.call('HSET', jobs_key, job_id, cjson.encode(data))
redis.call('ZREM', tag_prefix .. ':ready:' .. data.queue, job_id)
redis.call('ZREM', claimed_key, job_id)
local was_sched = redis.call('ZREM', scheduled_key, job_id)
redis.call('ZREM', expires_key, job_id)
redis.call('ZADD', terminal_key, tonumber(comp_ms), job_id)
local stats_key = string.sub(jobs_key, 1, -5) .. 'stats'
local qprefix = 'q:' .. data.queue .. ':'
local from_bucket = 'ready'
if prev_status == 'claimed' then
    from_bucket = 'claimed'
elseif was_sched == 1 then
    from_bucket = 'scheduled'
end
if redis.call('HINCRBY', stats_key, qprefix .. from_bucket, -1) <= 0 then
    redis.call('HDEL', stats_key, qprefix .. from_bucket)
end
redis.call('HINCRBY', stats_key, qprefix .. 'cancelled', 1)
return 1
"""

_STORE_EXPIRE_OVERDUE_LUA: Final[str] = """
local jobs_key = KEYS[1]
local expires_key = KEYS[2]
local scheduled_key = KEYS[3]
local terminal_key = KEYS[4]
local now_ms = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local tag_prefix = ARGV[3]
local items
if limit >= 0 then
    items = redis.call('ZRANGEBYSCORE', expires_key, '-inf', now_ms, 'LIMIT', 0, limit)
else
    items = redis.call('ZRANGEBYSCORE', expires_key, '-inf', now_ms)
end
local expired = 0
local stats_key = string.sub(jobs_key, 1, -5) .. 'stats'
for _, job_id in ipairs(items) do
    local raw = redis.call('HGET', jobs_key, job_id)
    if raw then
        local data = cjson.decode(raw)
        if data.status == 'ready' and data.expires_at_ms ~= nil and data.expires_at_ms ~= cjson.null and tonumber(data.expires_at_ms) <= now_ms then
            local comp_ms = data.completed_at_ms
            if comp_ms == nil or comp_ms == cjson.null then
                comp_ms = now_ms
            end
            data.status = 'expired'
            data.lease_until_ms = 0
            data.worker_id = cjson.null
            data.completed_at_ms = comp_ms
            data.updated_at_ms = now_ms
            redis.call('HSET', jobs_key, job_id, cjson.encode(data))
            redis.call('ZREM', tag_prefix .. ':ready:' .. data.queue, job_id)
            local was_sched = redis.call('ZREM', scheduled_key, job_id)
            redis.call('ZREM', expires_key, job_id)
            redis.call('ZADD', terminal_key, tonumber(comp_ms), job_id)
            local qprefix = 'q:' .. data.queue .. ':'
            local from_bucket = was_sched == 1 and 'scheduled' or 'ready'
            if redis.call('HINCRBY', stats_key, qprefix .. from_bucket, -1) <= 0 then
                redis.call('HDEL', stats_key, qprefix .. from_bucket)
            end
            redis.call('HINCRBY', stats_key, qprefix .. 'expired', 1)
            expired = expired + 1
        end
    end
end
return expired
"""

_STORE_REPLACE_PAYLOAD_LUA: Final[str] = """
local jobs_key = KEYS[1]
local job_id = ARGV[1]
local attempt = tonumber(ARGV[2])
local expected_b64 = ARGV[3]
local payload_b64 = ARGV[4]
local now_ms = tonumber(ARGV[5])
local scope = ARGV[6] or 'unfinished'
local raw = redis.call('HGET', jobs_key, job_id)
if not raw then
    return 0
end
local data = cjson.decode(raw)
local ok_status = false
if scope == 'unclaimed' then
    ok_status = (data.status == 'ready')
elseif scope == 'claimed' then
    ok_status = (data.status == 'claimed')
else
    ok_status = (data.status == 'ready' or data.status == 'claimed')
end
if not ok_status or tonumber(data.attempt) ~= attempt then
    return 0
end
if data.payload_b64 ~= expected_b64 then
    return 0
end
data.payload_b64 = payload_b64
data.updated_at_ms = now_ms
redis.call('HSET', jobs_key, job_id, cjson.encode(data))
return 1
"""

_STORE_GET_STATISTICS_LUA: Final[str] = """
local stats_key = KEYS[1]
local queue_filter = ARGV[1]
local ready = 0
local scheduled = 0
local claimed = 0
local completed = 0
local dead_letter = 0
local cancelled = 0
local expired = 0
local entries = redis.call('HGETALL', stats_key)
local prefix = ''
if queue_filter ~= '' then
    prefix = 'q:' .. queue_filter .. ':'
end
for i = 1, #entries, 2 do
    local field = entries[i]
    local count = tonumber(entries[i + 1]) or 0
    if count > 0 then
        local st = nil
        if queue_filter == '' then
            st = string.match(field, ':([^:]+)$')
        elseif string.sub(field, 1, #prefix) == prefix then
            st = string.sub(field, #prefix + 1)
        end
        if st == 'ready' then
            ready = ready + count
        elseif st == 'scheduled' then
            scheduled = scheduled + count
        elseif st == 'claimed' then
            claimed = claimed + count
        elseif st == 'completed' then
            completed = completed + count
        elseif st == 'dead_letter' then
            dead_letter = dead_letter + count
        elseif st == 'cancelled' then
            cancelled = cancelled + count
        elseif st == 'expired' then
            expired = expired + count
        end
    end
end
local total = ready + scheduled + claimed + completed + dead_letter + cancelled + expired
return {ready, scheduled, claimed, completed, dead_letter, cancelled, expired, total}
"""

_STORE_ACQUIRE_LEASE_LUA: Final[str] = """
local lease_key = KEYS[1]
local owner_id = ARGV[1]
local ttl_ms = tonumber(ARGV[2])
local current = redis.call('GET', lease_key)
if not current or current == owner_id then
    redis.call('SET', lease_key, owner_id, 'PX', ttl_ms)
    return 1
end
return 0
"""

_STORE_RELEASE_LEASE_LUA: Final[str] = """
local lease_key = KEYS[1]
local owner_id = ARGV[1]
if redis.call('GET', lease_key) == owner_id then
    redis.call('DEL', lease_key)
    return 1
end
return 0
"""


class RESPQueueStoreBase[NotificationSourceT: SyncNotificationSource | AsyncNotificationSource]:
    """Shared RESP key-space, Lua script preparation, and record serialization for Redis and Valkey queue stores."""

    __slots__ = (
        "_ack_keys",
        "_by_key_hash",
        "_cancel_keys",
        "_claimed_key",
        "_cleanup_keys",
        "_driver",
        "_enqueue_base_keys",
        "_expire_keys",
        "_expires_key",
        "_jobs_claimed_keys",
        "_jobs_key",
        "_jobs_only_keys",
        "_jobs_scheduled_keys",
        "_nack_keys",
        "_notification_source",
        "_order_key",
        "_prefix",
        "_release_keys",
        "_scheduled_key",
        "_seq_key",
        "_stats_key",
        "_stats_keys",
        "_tag",
        "_terminal_key",
    )

    def __init__(
        self,
        driver: Any,
        *,
        notification_source: NotificationSourceT | None = None,
        key_prefix: str = "vtb:queue",
    ) -> None:
        """Initialize shared RESP queue store state and precompute key strings and script tuples."""
        self._driver = driver
        self._notification_source: NotificationSourceT | None = notification_source
        self._prefix = key_prefix.strip(":") or "vtb:queue"
        self._tag = f"{{{self._prefix}}}"
        self._jobs_key = f"{self._tag}:jobs"
        self._order_key = f"{self._tag}:order"
        self._seq_key = f"{self._tag}:seq"
        self._scheduled_key = f"{self._tag}:scheduled"
        self._claimed_key = f"{self._tag}:claimed"
        self._expires_key = f"{self._tag}:expires"
        self._terminal_key = f"{self._tag}:terminal"
        self._by_key_hash = f"{self._tag}:by_key"
        self._stats_key = f"{self._tag}:stats"
        self._jobs_only_keys: tuple[str, ...] = (self._jobs_key,)
        self._jobs_claimed_keys: tuple[str, ...] = (self._jobs_key, self._claimed_key)
        self._jobs_scheduled_keys: tuple[str, ...] = (self._jobs_key, self._scheduled_key)
        self._enqueue_base_keys: tuple[str, ...] = (
            self._jobs_key,
            self._order_key,
            self._seq_key,
            self._scheduled_key,
            self._expires_key,
            self._by_key_hash,
        )
        self._ack_keys: tuple[str, ...] = (self._jobs_key, self._claimed_key, self._terminal_key, self._expires_key)
        self._nack_keys: tuple[str, ...] = (
            self._jobs_key,
            self._claimed_key,
            self._scheduled_key,
            self._terminal_key,
            self._expires_key,
        )
        self._release_keys: tuple[str, ...] = (
            self._jobs_key,
            self._claimed_key,
            self._scheduled_key,
            self._expires_key,
        )
        self._cancel_keys: tuple[str, ...] = (
            self._jobs_key,
            self._scheduled_key,
            self._terminal_key,
            self._expires_key,
        )
        self._expire_keys: tuple[str, ...] = (
            self._jobs_key,
            self._expires_key,
            self._scheduled_key,
            self._terminal_key,
        )
        self._cleanup_keys: tuple[str, ...] = (
            self._jobs_key,
            self._order_key,
            self._terminal_key,
            self._expires_key,
            self._claimed_key,
            self._by_key_hash,
        )
        self._stats_keys: tuple[str, ...] = (self._stats_key,)

    def _ready_key(self, queue: str) -> str:
        return f"{self._tag}:ready:{queue}"

    def _res_key(self, key: str) -> str:
        return f"{self._tag}:res:{key}"

    def _uniq_key(self, key: str) -> str:
        return f"{self._tag}:uniq:{key}"

    def _lease_key(self, lease_key: str) -> str:
        return f"{self._tag}:lease:{lease_key}"

    def _build_enqueue_args(self, entry: QueueEntry, now_ms: int) -> tuple[tuple[str, ...], list[str], str]:
        jid = entry.job_id or uuid.uuid4().hex
        record = {
            "job_id": jid,
            "queue": entry.queue,
            "task_name": entry.task_name,
            "payload_b64": base64.b64encode(entry.payload).decode("ascii"),
            "attempt": entry.attempt,
            "max_attempts": entry.max_attempts,
            "status": "ready",
            "lease_until_ms": entry.lease_until_ms,
            "scheduled_at_ms": entry.scheduled_at_ms,
            "headers": dict(entry.headers) if entry.headers else {},
            "priority": entry.priority,
            "expires_at_ms": entry.expires_at_ms,
            "completed_at_ms": entry.completed_at_ms,
            "worker_id": entry.worker_id,
            "heartbeat_at_ms": entry.heartbeat_at_ms,
            "result_b64": base64.b64encode(entry.result).decode("ascii") if entry.result is not None else None,
            "error": entry.error,
            "metadata": dict(entry.metadata) if entry.metadata else {},
            "cancel_requested": False,
            "created_at_ms": now_ms,
            "updated_at_ms": now_ms,
        }
        idem_key = ""
        if entry.headers:
            idem_key = str(entry.headers.get("key") or entry.headers.get("idempotency_key") or "")
        keys = (*self._enqueue_base_keys, self._ready_key(entry.queue))
        args = [
            jid,
            entry.queue,
            encode_json(record),
            str(now_ms),
            str(entry.scheduled_at_ms) if entry.scheduled_at_ms is not None else "",
            str(entry.priority),
            str(entry.expires_at_ms) if entry.expires_at_ms is not None else "",
            idem_key,
        ]
        return keys, args, jid

    def _prepare_enqueue_batch(
        self,
        entries: "Sequence[QueueEntry]",
    ) -> tuple[list[str], list[tuple[tuple[str, ...], list[str]]], dict[str, str]]:
        now_ms = int(time.time() * 1000)
        jids: list[str] = []
        prepared: list[tuple[tuple[str, ...], list[str]]] = []
        wakeups: dict[str, str] = {}
        for entry in entries:
            keys, args, jid = self._build_enqueue_args(entry, now_ms)
            jids.append(jid)
            prepared.append((keys, args))
            wakeups[entry.queue] = jid
        return jids, prepared, wakeups

    def _build_claim_call(
        self,
        queues: "Sequence[str]",
        limit: int,
        worker_id: str,
        lease_seconds: float,
    ) -> tuple[tuple[str, ...], list[str]]:
        now_ms = int(time.time() * 1000)
        lease_until_ms = now_ms + int(lease_seconds * 1000)
        keys = (self._jobs_key, self._claimed_key, self._expires_key, *(self._ready_key(q) for q in queues))
        args = [str(limit), worker_id, str(lease_until_ms), str(now_ms)]
        return keys, args

    @staticmethod
    def _build_ack_args(job_id: str, attempt: int, worker_id: str | None) -> list[str]:
        return [job_id, str(attempt), str(int(time.time() * 1000)), worker_id or ""]

    def _build_nack_args(
        self,
        job_id: str,
        attempt: int,
        error: str,
        retry_delay_s: float | None,
        worker_id: str | None,
    ) -> list[str]:
        delay_ms_str = str(int(retry_delay_s * 1000)) if retry_delay_s is not None else ""
        return [job_id, str(attempt), error, delay_ms_str, str(int(time.time() * 1000)), self._tag, worker_id or ""]

    def _build_release_args(
        self,
        job_id: str,
        attempt: int,
        worker_id: str | None,
        delay_seconds: float | None,
    ) -> list[str]:
        delay_ms_str = str(int(delay_seconds * 1000)) if delay_seconds is not None and delay_seconds > 0 else ""
        return [job_id, str(attempt), delay_ms_str, str(int(time.time() * 1000)), self._tag, worker_id or ""]

    @staticmethod
    def _build_heartbeat_args(job_ids: "Sequence[str]", worker_id: str, lease_seconds: float) -> list[str]:
        now_ms = int(time.time() * 1000)
        lease_until_ms = now_ms + int(lease_seconds * 1000)
        return [worker_id, str(lease_until_ms), str(now_ms), *job_ids]

    def _build_reap_args(self) -> list[str]:
        return [str(int(time.time() * 1000)), self._tag, str(_REAP_CHUNK_SIZE)]

    def _build_promote_args(self, limit: int) -> list[str]:
        return [str(int(time.time() * 1000)), str(limit), self._tag]

    def _build_cancel_args(self, job_id: str) -> list[str]:
        return [job_id, str(int(time.time() * 1000)), self._tag]

    @staticmethod
    def _build_cancel_claimed_args(
        job_id: str,
        attempt: int,
        worker_id: str | None,
        error: str | None,
    ) -> list[str]:
        return [
            job_id,
            str(attempt),
            "1" if error is not None else "0",
            error or "",
            str(int(time.time() * 1000)),
            worker_id or "",
        ]

    @staticmethod
    def _build_replace_payload_args(
        job_id: str,
        attempt: int,
        expected: bytes,
        payload: bytes,
        status_scope: Literal["unfinished", "unclaimed", "claimed"],
    ) -> list[str]:
        return [
            job_id,
            str(attempt),
            base64.b64encode(expected).decode("ascii"),
            base64.b64encode(payload).decode("ascii"),
            str(int(time.time() * 1000)),
            status_scope,
        ]

    def _build_interrupt_args(self, job_id: str, error: str | None) -> list[str]:
        return [
            job_id,
            "1" if error is not None else "0",
            error or "",
            str(int(time.time() * 1000)),
            self._tag,
        ]

    @staticmethod
    def _decode_claimed_records(raw_items: Any) -> list[QueueEntry]:
        if not raw_items:
            return []
        entries: list[QueueEntry] = []
        for raw in raw_items:
            decoded = _decode_json_value(raw)
            if isinstance(decoded, dict):
                entries.append(_record_to_entry(decoded))
        return entries

    @staticmethod
    def _decode_entry_or_none(raw: Any) -> QueueEntry | None:
        decoded = _decode_json_value(raw)
        if not isinstance(decoded, dict):
            return None
        return _record_to_entry(decoded)

    @staticmethod
    def _filter_entries_into(
        matched: list[QueueEntry],
        raw_records: Any,
        *,
        queue: str | None,
        status: str | None,
        limit: int,
    ) -> None:
        if not raw_records:
            return
        for raw in raw_records:
            if raw is None:
                continue
            decoded = _decode_json_value(raw)
            if not isinstance(decoded, dict):
                continue
            if queue is not None and decoded.get("queue") != queue:
                continue
            if status is not None and decoded.get("status") != status:
                continue
            matched.append(_record_to_entry(decoded))
            if len(matched) >= limit:
                return

    @staticmethod
    def _slice_ordered_chunk[T](
        items: list[T],
        first_id: str,
        offset: int,
        chunk: int,
        prev_first_id: str | None,
    ) -> tuple[list[T], str, bool]:
        if len(items) > chunk:
            return items[offset : offset + chunk], first_id, False
        if prev_first_id is not None and first_id == prev_first_id:
            return [], prev_first_id, True
        return items, first_id, len(items) < chunk

    @staticmethod
    def _decode_reservation_if_active(raw: Any, now_ms: int) -> QueueReservation | None:
        decoded = _decode_json_value(raw)
        if not isinstance(decoded, dict):
            return None
        exp = decoded.get("expires_at_ms")
        if exp is not None and int(exp) <= now_ms:
            return None
        return _record_to_reservation(decoded)

    @staticmethod
    def _first_due_delay_in_chunk(
        pairs: "Sequence[tuple[str, float]]",
        raw_records: Any,
        queue_set: frozenset[str],
        now_ms: int,
    ) -> float | None:
        if not pairs or not raw_records:
            return None
        for (_, score), raw in zip(pairs, raw_records, strict=False):
            if raw is None:
                continue
            sched_ms = int(score)
            if sched_ms <= now_ms:
                continue
            decoded = _decode_json_value(raw)
            if not isinstance(decoded, dict):
                continue
            if decoded.get("status") != "ready" or decoded.get("queue") not in queue_set:
                continue
            return compute_next_due_delay(sched_ms, now_ms)
        return None

    @staticmethod
    def _build_renew_claims_result(requested_ids: "Sequence[str]", raw: Any) -> QueueHeartbeatResult:
        touched_raw: Sequence[Any] = ()
        cancelled_raw: Sequence[Any] = ()
        if isinstance(raw, (list, tuple)) and len(raw) >= 2:
            touched_raw = raw[0] or ()
            cancelled_raw = raw[1] or ()
        cancelled_set = {_decode_str(jid) for jid in cancelled_raw}
        rows = [
            {"job_id": jid, "cancel_requested": jid in cancelled_set}
            for jid in (_decode_str(item) for item in touched_raw)
        ]
        return build_renewal_result(requested_ids, rows, id_column="job_id", cancel_column="cancel_requested")

    @staticmethod
    def _decode_statistics(raw: Any) -> dict[str, int]:
        counts = [int(v) for v in raw] if isinstance(raw, (list, tuple)) and len(raw) >= 8 else [0] * 8
        return {
            "ready": counts[0],
            "scheduled": counts[1],
            "claimed": counts[2],
            "completed": counts[3],
            "dead_letter": counts[4],
            "cancelled": counts[5],
            "expired": counts[6],
            "dlq": counts[4],
            "total": counts[7],
        }


class SyncRESPQueueStore(
    RESPQueueStoreBase[SyncNotificationSource],
    SyncQueueStore,
    SyncQueueCancelRequestCapable,
    SyncQueuePayloadCapable,
):
    """Synchronous RESP queue store implementing the full SyncQueueStore capability protocol."""

    __slots__ = ()

    def ensure_schema(self) -> None:
        """Schema-less RESP store initialization no-op."""
        return

    def enqueue(self, entry: QueueEntry) -> str:
        """Enqueue a single job entry and return its assigned job_id."""
        now_ms = int(time.time() * 1000)
        keys, args, jid = self._build_enqueue_args(entry, now_ms)
        self._driver.eval_script(_STORE_ENQUEUE_LUA, keys=keys, args=args)
        if self._notification_source is not None:
            self._notification_source.publish(f"vtb:queue:{entry.queue}", f"wakeup:{jid}")
        return jid

    def enqueue_many(self, entries: "Sequence[QueueEntry]") -> list[str]:
        """Bulk-enqueue job entries using pipelined EVAL chunks with deduplicated queue wakeups."""
        if not entries:
            return []
        jids, prepared, wakeups = self._prepare_enqueue_batch(entries)
        pipeline_fn: Callable[[list[tuple[Any, ...]]], Awaitable[Any]] | None = getattr(
            self._driver, "execute_pipeline", None
        )
        if callable(pipeline_fn):
            commands = [("EVAL", _STORE_ENQUEUE_LUA, len(keys), *keys, *args) for keys, args in prepared]
            for start in range(0, len(commands), _LIST_CHUNK_SIZE):
                pipeline_fn(commands[start : start + _LIST_CHUNK_SIZE])
        else:
            for keys, args in prepared:
                self._driver.eval_script(_STORE_ENQUEUE_LUA, keys=keys, args=args)
        if self._notification_source is not None:
            for queue_name, last_jid in wakeups.items():
                self._notification_source.publish(f"vtb:queue:{queue_name}", f"wakeup:{last_jid}")
        return jids

    def claim(
        self,
        queues: "Sequence[str]",
        *,
        limit: int = 1,
        worker_id: str,
        lease_seconds: float = 30.0,
    ) -> list[QueueEntry]:
        """Atomically claim up to limit ready jobs under a visibility lease."""
        if not queues or limit <= 0:
            return []
        keys, args = self._build_claim_call(queues, limit, worker_id, lease_seconds)
        raw_items = self._driver.eval_script(_STORE_CLAIM_LUA, keys=keys, args=args)
        return self._decode_claimed_records(raw_items)

    def ack(self, job_id: str, *, attempt: int, worker_id: str | None = None) -> bool:
        """Mark a fenced (job_id, attempt, worker_id) claim as completed."""
        res = self._driver.eval_script(
            _STORE_ACK_LUA,
            keys=self._ack_keys,
            args=self._build_ack_args(job_id, attempt, worker_id),
        )
        return int(res or 0) > 0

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
        res = self._driver.eval_script(
            _STORE_NACK_LUA,
            keys=self._nack_keys,
            args=self._build_nack_args(job_id, attempt, error, retry_delay_s, worker_id),
        )
        return int(res or 0) > 0

    def release(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        delay_seconds: float | None = None,
    ) -> bool:
        """Return a claimed job to ready status without incrementing attempt."""
        res = self._driver.eval_script(
            _STORE_RELEASE_LUA,
            keys=self._release_keys,
            args=self._build_release_args(job_id, attempt, worker_id, delay_seconds),
        )
        return int(res or 0) > 0

    def heartbeat(
        self,
        job_ids: "Sequence[str]",
        *,
        worker_id: str,
        lease_seconds: float,
    ) -> int:
        """Extend the visibility lease for active (job_ids, worker_id) claims."""
        if not job_ids:
            return 0
        res = self._driver.eval_script(
            _STORE_HEARTBEAT_LUA,
            keys=self._jobs_claimed_keys,
            args=self._build_heartbeat_args(job_ids, worker_id, lease_seconds),
        )
        return int(res or 0)

    def request_cancel(self, job_id: str) -> bool:
        """Flag an active claimed job as cancel-requested without clearing its worker lease."""
        if not job_id:
            return False
        res = self._driver.eval_script(
            _STORE_REQUEST_CANCEL_LUA,
            keys=self._jobs_only_keys,
            args=[job_id, str(int(time.time() * 1000))],
        )
        return int(res or 0) > 0

    def renew_claims(
        self,
        job_ids: "Sequence[str]",
        *,
        worker_id: str,
        lease_seconds: float,
    ) -> QueueHeartbeatResult:
        """Renew leases for job_ids and report renewed, missed, and cancel-requested jobs."""
        ids = normalize_job_ids(job_ids)
        if not ids:
            return QueueHeartbeatResult()
        res = self._driver.eval_script(
            _STORE_RENEW_CLAIMS_LUA,
            keys=self._jobs_claimed_keys,
            args=self._build_heartbeat_args(ids, worker_id, lease_seconds),
        )
        return self._build_renew_claims_result(ids, res)

    def reap_stale(self, *, lease_seconds: float = 300.0) -> int:
        """Reap abandoned in-flight claims in bounded Lua chunks until drained."""
        _ = lease_seconds
        args = self._build_reap_args()
        total = 0
        while True:
            reaped = int(self._driver.eval_script(_STORE_REAP_STALE_LUA, keys=self._ack_keys, args=args) or 0)
            total += reaped
            if reaped < _REAP_CHUNK_SIZE:
                break
        return total

    def promote_scheduled(self, *, limit: int = 100) -> int:
        """Promote due scheduled jobs into ready status."""
        res = self._driver.eval_script(
            _STORE_PROMOTE_SCHEDULED_LUA,
            keys=self._jobs_scheduled_keys,
            args=self._build_promote_args(limit),
        )
        return int(res or 0)

    def cancel(self, job_id: str) -> bool:
        """Cancel an enqueued or scheduled job."""
        res = self._driver.eval_script(
            _STORE_CANCEL_LUA,
            keys=self._cancel_keys,
            args=self._build_cancel_args(job_id),
        )
        return int(res or 0) > 0

    def cancel_claimed(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        error: str | None = None,
    ) -> bool:
        """Cancel a claimed job fenced by attempt and optional worker identifier."""
        res = self._driver.eval_script(
            _STORE_CANCEL_CLAIMED_LUA,
            keys=self._ack_keys,
            args=self._build_cancel_claimed_args(job_id, attempt, worker_id, error),
        )
        return int(res or 0) > 0

    def get_entry(self, job_id: str) -> QueueEntry | None:
        """Retrieve a specific queue entry by job_id."""
        raw = self._driver.execute_command("HGET", self._jobs_key, job_id)
        return self._decode_entry_or_none(raw)

    def list_entries(
        self,
        queue: str | None = None,
        *,
        status: str | None = None,
        limit: int = 100,
    ) -> list[QueueEntry]:
        """List queue entries matching optional queue and status up to limit using bounded chunks."""
        if limit <= 0:
            return []
        matched: list[QueueEntry] = []
        if queue is None and status is None:
            ordered_ids = self._driver.execute_command("ZRANGE", self._order_key, 0, limit - 1)
            if not ordered_ids:
                return []
            str_ids = [_decode_str(jid) for jid in ordered_ids[:limit]]
            for start in range(0, len(str_ids), _LIST_CHUNK_SIZE):
                chunk_ids = str_ids[start : start + _LIST_CHUNK_SIZE]
                raw_records = self._driver.execute_command("HMGET", self._jobs_key, *chunk_ids)
                self._filter_entries_into(matched, raw_records, queue=None, status=None, limit=limit)
                if len(matched) >= limit:
                    break
            return matched

        offset = 0
        prev_first_id: str | None = None
        while len(matched) < limit:
            ordered_ids = self._driver.execute_command("ZRANGE", self._order_key, offset, offset + _LIST_CHUNK_SIZE - 1)
            if not ordered_ids:
                break
            str_ids = [_decode_str(jid) for jid in ordered_ids]
            batch_ids, prev_first_id, done = self._slice_ordered_chunk(
                str_ids, str_ids[0], offset, _LIST_CHUNK_SIZE, prev_first_id
            )
            if not batch_ids:
                break
            raw_records = self._driver.execute_command("HMGET", self._jobs_key, *batch_ids)
            self._filter_entries_into(matched, raw_records, queue=queue, status=status, limit=limit)
            if done:
                break
            offset += _LIST_CHUNK_SIZE
        return matched

    def get_statistics(self, queue: str | None = None) -> dict[str, int]:
        """Return aggregated per-status, DLQ, and total counts from maintained counter hash."""
        res = self._driver.eval_script(
            _STORE_GET_STATISTICS_LUA,
            keys=self._stats_keys,
            args=[queue or "", str(int(time.time() * 1000))],
        )
        return self._decode_statistics(res)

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
        res = self._driver.eval_script(
            _STORE_REPLACE_PAYLOAD_LUA,
            keys=self._jobs_only_keys,
            args=self._build_replace_payload_args(job_id, attempt, expected, payload, status_scope),
        )
        return int(res or 0) > 0

    def cleanup_terminal(self, *, before_ms: int, limit: int | None = None) -> int:
        """Delete terminal queue records completed before before_ms up to limit."""
        res = self._driver.eval_script(
            _STORE_CLEANUP_TERMINAL_LUA,
            keys=self._cleanup_keys,
            args=[str(before_ms), str(limit) if limit is not None else "-1"],
        )
        return int(res or 0)

    def get_entry_by_key(self, key: str, *, queue: str | None = None) -> QueueEntry | None:
        """Retrieve a queue entry matching idempotency key and optional queue."""
        field = f"q:{queue}:{key}" if queue is not None else f"any:{key}"
        jid_raw = self._driver.execute_command("HGET", self._by_key_hash, field)
        if jid_raw is not None:
            return self.get_entry(_decode_str(jid_raw))
        return None

    def reserve_identity(
        self,
        key: str,
        *,
        job_id: str,
        task_name: str,
        ttl_seconds: float | None = None,
    ) -> QueueReservation | None:
        """Acquire a single-winner reservation, returning None when acquired or the existing owner."""
        now_ms = int(time.time() * 1000)
        ttl_ms = int(ttl_seconds * 1000) if ttl_seconds is not None else -1
        existing_raw = self._driver.eval_script(
            _STORE_RESERVE_IDENTITY_LUA,
            keys=(self._res_key(key),),
            args=[key, job_id, task_name, str(now_ms), str(ttl_ms)],
        )
        if existing_raw is None:
            return None
        decoded = _decode_json_value(existing_raw)
        return _record_to_reservation(decoded) if isinstance(decoded, dict) else None

    def get_reservation(self, key: str) -> QueueReservation | None:
        """Retrieve an active identity reservation for key, or None."""
        now_ms = int(time.time() * 1000)
        raw = self._driver.execute_command("GET", self._res_key(key))
        return self._decode_reservation_if_active(raw, now_ms)

    def reset_identity(self, key: str, *, expected_job_id: str | None = None) -> bool:
        """Release an identity reservation, optionally fenced by expected_job_id."""
        res = self._driver.eval_script(
            _STORE_RESET_IDENTITY_LUA,
            keys=(self._res_key(key),),
            args=[expected_job_id or ""],
        )
        return int(res or 0) > 0

    def assign_worker(self, job_id: str, *, worker_id: str, attempt: int) -> bool:
        """Record worker_id assignment for an active fenced claim."""
        res = self._driver.eval_script(
            _STORE_ASSIGN_WORKER_LUA,
            keys=self._jobs_only_keys,
            args=[job_id, worker_id, str(attempt), str(int(time.time() * 1000))],
        )
        return int(res or 0) > 0

    def touch_heartbeats(self, job_ids: "Sequence[str]", *, heartbeat_at_ms: int) -> int:
        """Update heartbeat_at_ms for active claimed jobs and return updated count."""
        if not job_ids:
            return 0
        res = self._driver.eval_script(
            _STORE_TOUCH_HEARTBEATS_LUA,
            keys=self._jobs_only_keys,
            args=[str(heartbeat_at_ms), str(int(time.time() * 1000)), *job_ids],
        )
        return int(res or 0)

    def null_heartbeats(self, job_ids: "Sequence[str]") -> int:
        """Clear heartbeat_at_ms for the given job_ids and return updated count."""
        if not job_ids:
            return 0
        res = self._driver.eval_script(
            _STORE_NULL_HEARTBEATS_LUA,
            keys=self._jobs_only_keys,
            args=[str(int(time.time() * 1000)), *job_ids],
        )
        return int(res or 0)

    def interrupt_task(self, job_id: str, *, error: str | None = None) -> bool:
        """Interrupt a pending or running job with optional error detail."""
        res = self._driver.eval_script(
            _STORE_INTERRUPT_TASK_LUA,
            keys=self._nack_keys,
            args=self._build_interrupt_args(job_id, error),
        )
        return int(res or 0) > 0

    def expire_overdue(self, *, now_ms: int, limit: int | None = None) -> int:
        """Mark overdue jobs with expires_at_ms <= now_ms as expired up to limit."""
        res = self._driver.eval_script(
            _STORE_EXPIRE_OVERDUE_LUA,
            keys=self._expire_keys,
            args=[str(now_ms), str(limit) if limit is not None else "-1", self._tag],
        )
        return int(res or 0)

    def next_due_delay(self, queues: "Sequence[str]") -> float | None:
        """Return the delay in seconds until the next scheduled job is due, stopping on the first match."""
        if not queues:
            return None
        queue_set = frozenset(queues)
        now_ms = int(time.time() * 1000)
        offset = 0
        prev_first_id: str | None = None
        while True:
            zrange_raw = self._driver.execute_command(
                "ZRANGE", self._scheduled_key, offset, offset + _LIST_CHUNK_SIZE - 1, "WITHSCORES"
            )
            pairs = _parse_zrange_withscores(zrange_raw)
            if not pairs:
                return None
            batch_pairs, prev_first_id, done = self._slice_ordered_chunk(
                pairs, pairs[0][0], offset, _LIST_CHUNK_SIZE, prev_first_id
            )
            if not batch_pairs:
                return None
            jids = [jid for jid, _ in batch_pairs]
            raw_records = self._driver.execute_command("HMGET", self._jobs_key, *jids)
            delay = self._first_due_delay_in_chunk(batch_pairs, raw_records, queue_set, now_ms)
            if delay is not None:
                return delay
            if done:
                return None
            offset += _LIST_CHUNK_SIZE

    def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
        """Reserve an idempotency key for ttl_seconds."""
        ttl_ms = max(1, int(ttl_seconds * 1000))
        res = self._driver.execute_command("SET", self._uniq_key(key), "1", "NX", "PX", ttl_ms)
        return bool(res)

    def release_unique_key(self, key: str) -> bool:
        """Release an idempotency key reservation."""
        res = self._driver.execute_command("DEL", self._uniq_key(key))
        return int(res or 0) > 0

    def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        """Attempt to acquire a distributed leader lease for a cron or coordination slot."""
        ttl_ms = max(1, int(ttl_seconds * 1000))
        res = self._driver.eval_script(
            _STORE_ACQUIRE_LEASE_LUA,
            keys=(self._lease_key(lease_key),),
            args=[owner_id, str(ttl_ms)],
        )
        return int(res or 0) == 1

    def release_lease(self, lease_key: str, *, owner_id: str) -> bool:
        """Release a held distributed leader lease."""
        res = self._driver.eval_script(
            _STORE_RELEASE_LEASE_LUA,
            keys=(self._lease_key(lease_key),),
            args=[owner_id],
        )
        return int(res or 0) == 1

    def close(self) -> None:
        """Close backing store connections and release resources."""
        self._driver.close()


class AsyncRESPQueueStore(
    RESPQueueStoreBase[AsyncNotificationSource],
    AsyncQueueStore,
    AsyncQueueCancelRequestCapable,
    AsyncQueuePayloadCapable,
):
    """Asynchronous RESP queue store implementing the full AsyncQueueStore capability protocol."""

    __slots__ = ()

    async def ensure_schema(self) -> None:
        """Schema-less RESP store initialization no-op."""
        return

    async def enqueue(self, entry: QueueEntry) -> str:
        """Enqueue a single job entry and return its assigned job_id."""
        now_ms = int(time.time() * 1000)
        keys, args, jid = self._build_enqueue_args(entry, now_ms)
        await self._driver.eval_script(_STORE_ENQUEUE_LUA, keys=keys, args=args)
        if self._notification_source is not None:
            await self._notification_source.publish(f"vtb:queue:{entry.queue}", f"wakeup:{jid}")
        return jid

    async def enqueue_many(self, entries: "Sequence[QueueEntry]") -> list[str]:
        """Bulk-enqueue job entries using pipelined EVAL chunks with deduplicated queue wakeups."""
        if not entries:
            return []
        jids, prepared, wakeups = self._prepare_enqueue_batch(entries)
        pipeline_fn: Callable[[list[tuple[Any, ...]]], Awaitable[Any]] | None = getattr(
            self._driver, "execute_pipeline", None
        )
        if callable(pipeline_fn):
            commands = [("EVAL", _STORE_ENQUEUE_LUA, len(keys), *keys, *args) for keys, args in prepared]
            for start in range(0, len(commands), _LIST_CHUNK_SIZE):
                await pipeline_fn(commands[start : start + _LIST_CHUNK_SIZE])
        else:
            for keys, args in prepared:
                await self._driver.eval_script(_STORE_ENQUEUE_LUA, keys=keys, args=args)
        if self._notification_source is not None:
            for queue_name, last_jid in wakeups.items():
                await self._notification_source.publish(f"vtb:queue:{queue_name}", f"wakeup:{last_jid}")
        return jids

    async def claim(
        self,
        queues: "Sequence[str]",
        *,
        limit: int = 1,
        worker_id: str,
        lease_seconds: float = 30.0,
    ) -> list[QueueEntry]:
        """Atomically claim up to limit ready jobs under a visibility lease."""
        if not queues or limit <= 0:
            return []
        keys, args = self._build_claim_call(queues, limit, worker_id, lease_seconds)
        raw_items = await self._driver.eval_script(_STORE_CLAIM_LUA, keys=keys, args=args)
        return self._decode_claimed_records(raw_items)

    async def ack(self, job_id: str, *, attempt: int, worker_id: str | None = None) -> bool:
        """Mark a fenced (job_id, attempt, worker_id) claim as completed."""
        res = await self._driver.eval_script(
            _STORE_ACK_LUA,
            keys=self._ack_keys,
            args=self._build_ack_args(job_id, attempt, worker_id),
        )
        return int(res or 0) > 0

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
        res = await self._driver.eval_script(
            _STORE_NACK_LUA,
            keys=self._nack_keys,
            args=self._build_nack_args(job_id, attempt, error, retry_delay_s, worker_id),
        )
        return int(res or 0) > 0

    async def release(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        delay_seconds: float | None = None,
    ) -> bool:
        """Return a claimed job to ready status without incrementing attempt."""
        res = await self._driver.eval_script(
            _STORE_RELEASE_LUA,
            keys=self._release_keys,
            args=self._build_release_args(job_id, attempt, worker_id, delay_seconds),
        )
        return int(res or 0) > 0

    async def heartbeat(
        self,
        job_ids: "Sequence[str]",
        *,
        worker_id: str,
        lease_seconds: float,
    ) -> int:
        """Extend the visibility lease for active (job_ids, worker_id) claims."""
        if not job_ids:
            return 0
        res = await self._driver.eval_script(
            _STORE_HEARTBEAT_LUA,
            keys=self._jobs_claimed_keys,
            args=self._build_heartbeat_args(job_ids, worker_id, lease_seconds),
        )
        return int(res or 0)

    async def request_cancel(self, job_id: str) -> bool:
        """Flag an active claimed job as cancel-requested without clearing its worker lease."""
        if not job_id:
            return False
        res = await self._driver.eval_script(
            _STORE_REQUEST_CANCEL_LUA,
            keys=self._jobs_only_keys,
            args=[job_id, str(int(time.time() * 1000))],
        )
        return int(res or 0) > 0

    async def renew_claims(
        self,
        job_ids: "Sequence[str]",
        *,
        worker_id: str,
        lease_seconds: float,
    ) -> QueueHeartbeatResult:
        """Renew leases for job_ids and report renewed, missed, and cancel-requested jobs."""
        ids = normalize_job_ids(job_ids)
        if not ids:
            return QueueHeartbeatResult()
        res = await self._driver.eval_script(
            _STORE_RENEW_CLAIMS_LUA,
            keys=self._jobs_claimed_keys,
            args=self._build_heartbeat_args(ids, worker_id, lease_seconds),
        )
        return self._build_renew_claims_result(ids, res)

    async def reap_stale(self, *, lease_seconds: float = 300.0) -> int:
        """Reap abandoned in-flight claims in bounded Lua chunks until drained."""
        _ = lease_seconds
        args = self._build_reap_args()
        total = 0
        while True:
            reaped = int(await self._driver.eval_script(_STORE_REAP_STALE_LUA, keys=self._ack_keys, args=args) or 0)
            total += reaped
            if reaped < _REAP_CHUNK_SIZE:
                break
        return total

    async def promote_scheduled(self, *, limit: int = 100) -> int:
        """Promote due scheduled jobs into ready status."""
        res = await self._driver.eval_script(
            _STORE_PROMOTE_SCHEDULED_LUA,
            keys=self._jobs_scheduled_keys,
            args=self._build_promote_args(limit),
        )
        return int(res or 0)

    async def cancel(self, job_id: str) -> bool:
        """Cancel an enqueued or scheduled job."""
        res = await self._driver.eval_script(
            _STORE_CANCEL_LUA,
            keys=self._cancel_keys,
            args=self._build_cancel_args(job_id),
        )
        return int(res or 0) > 0

    async def cancel_claimed(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        error: str | None = None,
    ) -> bool:
        """Cancel a claimed job fenced by attempt and optional worker identifier."""
        res = await self._driver.eval_script(
            _STORE_CANCEL_CLAIMED_LUA,
            keys=self._ack_keys,
            args=self._build_cancel_claimed_args(job_id, attempt, worker_id, error),
        )
        return int(res or 0) > 0

    async def get_entry(self, job_id: str) -> QueueEntry | None:
        """Retrieve a specific queue entry by job_id."""
        raw = await self._driver.execute_command("HGET", self._jobs_key, job_id)
        return self._decode_entry_or_none(raw)

    async def list_entries(
        self,
        queue: str | None = None,
        *,
        status: str | None = None,
        limit: int = 100,
    ) -> list[QueueEntry]:
        """List queue entries matching optional queue and status up to limit using bounded chunks."""
        if limit <= 0:
            return []
        matched: list[QueueEntry] = []
        if queue is None and status is None:
            ordered_ids = await self._driver.execute_command("ZRANGE", self._order_key, 0, limit - 1)
            if not ordered_ids:
                return []
            str_ids = [_decode_str(jid) for jid in ordered_ids[:limit]]
            for start in range(0, len(str_ids), _LIST_CHUNK_SIZE):
                chunk_ids = str_ids[start : start + _LIST_CHUNK_SIZE]
                raw_records = await self._driver.execute_command("HMGET", self._jobs_key, *chunk_ids)
                self._filter_entries_into(matched, raw_records, queue=None, status=None, limit=limit)
                if len(matched) >= limit:
                    break
            return matched

        offset = 0
        prev_first_id: str | None = None
        while len(matched) < limit:
            ordered_ids = await self._driver.execute_command(
                "ZRANGE", self._order_key, offset, offset + _LIST_CHUNK_SIZE - 1
            )
            if not ordered_ids:
                break
            str_ids = [_decode_str(jid) for jid in ordered_ids]
            batch_ids, prev_first_id, done = self._slice_ordered_chunk(
                str_ids, str_ids[0], offset, _LIST_CHUNK_SIZE, prev_first_id
            )
            if not batch_ids:
                break
            raw_records = await self._driver.execute_command("HMGET", self._jobs_key, *batch_ids)
            self._filter_entries_into(matched, raw_records, queue=queue, status=status, limit=limit)
            if done:
                break
            offset += _LIST_CHUNK_SIZE
        return matched

    async def get_statistics(self, queue: str | None = None) -> dict[str, int]:
        """Return aggregated per-status, DLQ, and total counts from maintained counter hash."""
        res = await self._driver.eval_script(
            _STORE_GET_STATISTICS_LUA,
            keys=self._stats_keys,
            args=[queue or "", str(int(time.time() * 1000))],
        )
        return self._decode_statistics(res)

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
        res = await self._driver.eval_script(
            _STORE_REPLACE_PAYLOAD_LUA,
            keys=self._jobs_only_keys,
            args=self._build_replace_payload_args(job_id, attempt, expected, payload, status_scope),
        )
        return int(res or 0) > 0

    async def cleanup_terminal(self, *, before_ms: int, limit: int | None = None) -> int:
        """Delete terminal queue records completed before before_ms up to limit."""
        res = await self._driver.eval_script(
            _STORE_CLEANUP_TERMINAL_LUA,
            keys=self._cleanup_keys,
            args=[str(before_ms), str(limit) if limit is not None else "-1"],
        )
        return int(res or 0)

    async def get_entry_by_key(self, key: str, *, queue: str | None = None) -> QueueEntry | None:
        """Retrieve a queue entry matching idempotency key and optional queue."""
        field = f"q:{queue}:{key}" if queue is not None else f"any:{key}"
        jid_raw = await self._driver.execute_command("HGET", self._by_key_hash, field)
        if jid_raw is not None:
            return await self.get_entry(_decode_str(jid_raw))
        return None

    async def reserve_identity(
        self,
        key: str,
        *,
        job_id: str,
        task_name: str,
        ttl_seconds: float | None = None,
    ) -> QueueReservation | None:
        """Acquire a single-winner reservation, returning None when acquired or the existing owner."""
        now_ms = int(time.time() * 1000)
        ttl_ms = int(ttl_seconds * 1000) if ttl_seconds is not None else -1
        existing_raw = await self._driver.eval_script(
            _STORE_RESERVE_IDENTITY_LUA,
            keys=(self._res_key(key),),
            args=[key, job_id, task_name, str(now_ms), str(ttl_ms)],
        )
        if existing_raw is None:
            return None
        decoded = _decode_json_value(existing_raw)
        return _record_to_reservation(decoded) if isinstance(decoded, dict) else None

    async def get_reservation(self, key: str) -> QueueReservation | None:
        """Retrieve an active identity reservation for key, or None."""
        now_ms = int(time.time() * 1000)
        raw = await self._driver.execute_command("GET", self._res_key(key))
        return self._decode_reservation_if_active(raw, now_ms)

    async def reset_identity(self, key: str, *, expected_job_id: str | None = None) -> bool:
        """Release an identity reservation, optionally fenced by expected_job_id."""
        res = await self._driver.eval_script(
            _STORE_RESET_IDENTITY_LUA,
            keys=(self._res_key(key),),
            args=[expected_job_id or ""],
        )
        return int(res or 0) > 0

    async def assign_worker(self, job_id: str, *, worker_id: str, attempt: int) -> bool:
        """Record worker_id assignment for an active fenced claim."""
        res = await self._driver.eval_script(
            _STORE_ASSIGN_WORKER_LUA,
            keys=self._jobs_only_keys,
            args=[job_id, worker_id, str(attempt), str(int(time.time() * 1000))],
        )
        return int(res or 0) > 0

    async def touch_heartbeats(self, job_ids: "Sequence[str]", *, heartbeat_at_ms: int) -> int:
        """Update heartbeat_at_ms for active claimed jobs and return updated count."""
        if not job_ids:
            return 0
        res = await self._driver.eval_script(
            _STORE_TOUCH_HEARTBEATS_LUA,
            keys=self._jobs_only_keys,
            args=[str(heartbeat_at_ms), str(int(time.time() * 1000)), *job_ids],
        )
        return int(res or 0)

    async def null_heartbeats(self, job_ids: "Sequence[str]") -> int:
        """Clear heartbeat_at_ms for the given job_ids and return updated count."""
        if not job_ids:
            return 0
        res = await self._driver.eval_script(
            _STORE_NULL_HEARTBEATS_LUA,
            keys=self._jobs_only_keys,
            args=[str(int(time.time() * 1000)), *job_ids],
        )
        return int(res or 0)

    async def interrupt_task(self, job_id: str, *, error: str | None = None) -> bool:
        """Interrupt a pending or running job with optional error detail."""
        res = await self._driver.eval_script(
            _STORE_INTERRUPT_TASK_LUA,
            keys=self._nack_keys,
            args=self._build_interrupt_args(job_id, error),
        )
        return int(res or 0) > 0

    async def expire_overdue(self, *, now_ms: int, limit: int | None = None) -> int:
        """Mark overdue jobs with expires_at_ms <= now_ms as expired up to limit."""
        res = await self._driver.eval_script(
            _STORE_EXPIRE_OVERDUE_LUA,
            keys=self._expire_keys,
            args=[str(now_ms), str(limit) if limit is not None else "-1", self._tag],
        )
        return int(res or 0)

    async def next_due_delay(self, queues: "Sequence[str]") -> float | None:
        """Return the delay in seconds until the next scheduled job is due, stopping on the first match."""
        if not queues:
            return None
        queue_set = frozenset(queues)
        now_ms = int(time.time() * 1000)
        offset = 0
        prev_first_id: str | None = None
        while True:
            zrange_raw = await self._driver.execute_command(
                "ZRANGE", self._scheduled_key, offset, offset + _LIST_CHUNK_SIZE - 1, "WITHSCORES"
            )
            pairs = _parse_zrange_withscores(zrange_raw)
            if not pairs:
                return None
            batch_pairs, prev_first_id, done = self._slice_ordered_chunk(
                pairs, pairs[0][0], offset, _LIST_CHUNK_SIZE, prev_first_id
            )
            if not batch_pairs:
                return None
            jids = [jid for jid, _ in batch_pairs]
            raw_records = await self._driver.execute_command("HMGET", self._jobs_key, *jids)
            delay = self._first_due_delay_in_chunk(batch_pairs, raw_records, queue_set, now_ms)
            if delay is not None:
                return delay
            if done:
                return None
            offset += _LIST_CHUNK_SIZE

    async def reserve_unique_key(self, key: str, *, ttl_seconds: float) -> bool:
        """Reserve an idempotency key for ttl_seconds."""
        ttl_ms = max(1, int(ttl_seconds * 1000))
        res = await self._driver.execute_command("SET", self._uniq_key(key), "1", "NX", "PX", ttl_ms)
        return bool(res)

    async def release_unique_key(self, key: str) -> bool:
        """Release an idempotency key reservation."""
        res = await self._driver.execute_command("DEL", self._uniq_key(key))
        return int(res or 0) > 0

    async def acquire_lease(self, lease_key: str, *, owner_id: str, ttl_seconds: float) -> bool:
        """Attempt to acquire a distributed leader lease for a cron or coordination slot."""
        ttl_ms = max(1, int(ttl_seconds * 1000))
        res = await self._driver.eval_script(
            _STORE_ACQUIRE_LEASE_LUA,
            keys=(self._lease_key(lease_key),),
            args=[owner_id, str(ttl_ms)],
        )
        return int(res or 0) == 1

    async def release_lease(self, lease_key: str, *, owner_id: str) -> bool:
        """Release a held distributed leader lease."""
        res = await self._driver.eval_script(
            _STORE_RELEASE_LEASE_LUA,
            keys=(self._lease_key(lease_key),),
            args=[owner_id],
        )
        return int(res or 0) == 1

    async def aclose(self) -> None:
        """Close backing store connections and release resources."""
        await self._driver.close()


def _decode_str(raw: Any) -> str:
    if isinstance(raw, bytes):
        return raw.decode("utf-8")
    return str(raw)


def _decode_json_value(raw: Any) -> Any:
    if raw is None:
        return None
    raw_bytes = raw.encode("utf-8") if isinstance(raw, str) else bytes(raw)
    return decode_json(raw_bytes)


def _record_to_entry(rec: dict[str, Any]) -> QueueEntry:
    payload_b64 = rec.get("payload_b64")
    payload = base64.b64decode(payload_b64) if isinstance(payload_b64, str) else b""
    result_b64 = rec.get("result_b64")
    result = base64.b64decode(result_b64) if isinstance(result_b64, str) else None
    sched = rec.get("scheduled_at_ms")
    exp = rec.get("expires_at_ms")
    comp = rec.get("completed_at_ms")
    hb = rec.get("heartbeat_at_ms")
    worker_id = rec.get("worker_id")
    error = rec.get("error")
    return QueueEntry(
        job_id=str(rec["job_id"]),
        queue=str(rec["queue"]),
        task_name=str(rec["task_name"]),
        payload=payload,
        attempt=int(rec.get("attempt", 1)),
        max_attempts=int(rec.get("max_attempts", 3)),
        lease_until_ms=int(rec.get("lease_until_ms", 0)),
        scheduled_at_ms=int(sched) if sched is not None else None,
        headers=parse_headers(rec.get("headers")),
        priority=int(rec.get("priority", 0)),
        expires_at_ms=int(exp) if exp is not None else None,
        completed_at_ms=int(comp) if comp is not None else None,
        worker_id=str(worker_id) if worker_id is not None else None,
        heartbeat_at_ms=int(hb) if hb is not None else None,
        result=result,
        error=str(error) if error is not None else None,
        metadata=parse_metadata(rec.get("metadata")),
    )


def _record_to_reservation(rec: dict[str, Any]) -> QueueReservation:
    return QueueReservation(
        key=str(rec["key"]),
        job_id=str(rec["job_id"]),
        task_name=str(rec["task_name"]),
        created_at_ms=int(rec["created_at_ms"]),
    )


def _parse_zrange_withscores(raw: Any) -> list[tuple[str, float]]:
    if not raw:
        return []
    if isinstance(raw[0], (list, tuple)) and len(raw[0]) == 2:
        return [(_decode_str(item[0]), float(item[1])) for item in raw]
    return [(_decode_str(raw[idx]), float(raw[idx + 1])) for idx in range(0, len(raw) - 1, 2)]
