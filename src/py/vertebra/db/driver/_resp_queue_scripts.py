"""Shared RESP3 Lua scripts for durable queue stores."""

from __future__ import annotations

from typing import Final

__all__ = (
    "_STORE_ACK_LUA",
    "_STORE_ACQUIRE_LEASE_LUA",
    "_STORE_ASSIGN_WORKER_LUA",
    "_STORE_CANCEL_LUA",
    "_STORE_CLAIM_LUA",
    "_STORE_CLEANUP_TERMINAL_LUA",
    "_STORE_ENQUEUE_LUA",
    "_STORE_EXPIRE_OVERDUE_LUA",
    "_STORE_HEARTBEAT_LUA",
    "_STORE_INTERRUPT_TASK_LUA",
    "_STORE_NACK_LUA",
    "_STORE_NULL_HEARTBEATS_LUA",
    "_STORE_PROMOTE_SCHEDULED_LUA",
    "_STORE_REAP_STALE_LUA",
    "_STORE_RELEASE_LEASE_LUA",
    "_STORE_RELEASE_LUA",
    "_STORE_RESERVE_IDENTITY_LUA",
    "_STORE_RESET_IDENTITY_LUA",
    "_STORE_TOUCH_HEARTBEATS_LUA",
)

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
data.seq = seq
redis.call('HSET', jobs_key, job_id, cjson.encode(data))
redis.call('ZADD', order_key, seq, job_id)
if scheduled_at_ms ~= '' and tonumber(scheduled_at_ms) > now_ms then
    redis.call('ZADD', scheduled_key, tonumber(scheduled_at_ms), job_id)
else
    local score = (-priority * 1000000) + seq
    redis.call('ZADD', ready_key, score, job_id)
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
local limit = tonumber(ARGV[1])
local worker_id = ARGV[2]
local lease_until_ms = tonumber(ARGV[3])
local now_ms = tonumber(ARGV[4])
local claimed = {}
for i = 3, #KEYS do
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
                data.updated_at_ms = now_ms
                local updated = cjson.encode(data)
                redis.call('HSET', jobs_key, job_id, updated)
                redis.call('ZADD', claimed_key, lease_until_ms, job_id)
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
data.completed_at_ms = comp_ms
data.updated_at_ms = now_ms
redis.call('HSET', jobs_key, job_id, cjson.encode(data))
redis.call('ZREM', claimed_key, job_id)
redis.call('ZREM', expires_key, job_id)
redis.call('ZADD', terminal_key, tonumber(comp_ms), job_id)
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
data.updated_at_ms = now_ms
if tonumber(data.attempt) >= tonumber(data.max_attempts) or retry_delay_ms == '' then
    local comp_ms = data.completed_at_ms
    if comp_ms == nil or comp_ms == cjson.null then
        comp_ms = now_ms
    end
    data.status = 'dead_letter'
    data.completed_at_ms = comp_ms
    redis.call('ZREM', expires_key, job_id)
    redis.call('ZADD', terminal_key, tonumber(comp_ms), job_id)
else
    data.attempt = tonumber(data.attempt) + 1
    data.status = 'ready'
    local delay_val = tonumber(retry_delay_ms)
    if delay_val and delay_val > 0 then
        local sched = now_ms + delay_val
        data.scheduled_at_ms = sched
        redis.call('ZADD', scheduled_key, sched, job_id)
    else
        data.scheduled_at_ms = cjson.null
        local prio = tonumber(data.priority or 0)
        local seq = tonumber(data.seq or 0)
        local ready_key = tag_prefix .. ':ready:' .. data.queue
        redis.call('ZADD', ready_key, (-prio * 1000000) + seq, job_id)
    end
end
redis.call('HSET', jobs_key, job_id, cjson.encode(data))
return 1
"""

_STORE_RELEASE_LUA: Final[str] = """
local jobs_key = KEYS[1]
local claimed_key = KEYS[2]
local scheduled_key = KEYS[3]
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
data.updated_at_ms = now_ms
local delay_val = tonumber(delay_ms)
if delay_val and delay_val > 0 then
    local sched = now_ms + delay_val
    data.scheduled_at_ms = sched
    redis.call('ZADD', scheduled_key, sched, job_id)
else
    data.scheduled_at_ms = cjson.null
    local prio = tonumber(data.priority or 0)
    local seq = tonumber(data.seq or 0)
    local ready_key = tag_prefix .. ':ready:' .. data.queue
    redis.call('ZADD', ready_key, (-prio * 1000000) + seq, job_id)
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

_STORE_REAP_STALE_LUA: Final[str] = """
local jobs_key = KEYS[1]
local claimed_key = KEYS[2]
local terminal_key = KEYS[3]
local expires_key = KEYS[4]
local now_ms = tonumber(ARGV[1])
local tag_prefix = ARGV[2]
local stale = redis.call('ZRANGEBYSCORE', claimed_key, '-inf', now_ms)
local reaped = 0
for _, job_id in ipairs(stale) do
    redis.call('ZREM', claimed_key, job_id)
    local raw = redis.call('HGET', jobs_key, job_id)
    if raw then
        local data = cjson.decode(raw)
        if data.status == 'claimed' then
            data.worker_id = cjson.null
            data.lease_until_ms = 0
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
            else
                data.status = 'ready'
                data.attempt = tonumber(data.attempt) + 1
                local prio = tonumber(data.priority or 0)
                local seq = tonumber(data.seq or 0)
                local ready_key = tag_prefix .. ':ready:' .. data.queue
                redis.call('ZADD', ready_key, (-prio * 1000000) + seq, job_id)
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
redis.call('ZREM', scheduled_key, job_id)
redis.call('ZREM', expires_key, job_id)
redis.call('ZADD', terminal_key, tonumber(comp_ms), job_id)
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
for _, job_id in ipairs(items) do
    local raw = redis.call('HGET', jobs_key, job_id)
    if raw then
        local data = cjson.decode(raw)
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
redis.call('ZREM', scheduled_key, job_id)
redis.call('ZREM', expires_key, job_id)
redis.call('ZADD', terminal_key, tonumber(comp_ms), job_id)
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
            redis.call('ZREM', scheduled_key, job_id)
            redis.call('ZREM', expires_key, job_id)
            redis.call('ZADD', terminal_key, tonumber(comp_ms), job_id)
            expired = expired + 1
        end
    end
end
return expired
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
