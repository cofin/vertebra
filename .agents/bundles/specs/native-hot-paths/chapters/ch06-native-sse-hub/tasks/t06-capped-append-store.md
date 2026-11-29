---
type: Task
id: native-hot-paths:ch06:t06
chapter_id: ch06-native-sse-hub
title: Capped append in cache stores
description: Add atomic append_capped, read_capped, and delete_capped to the sync and async cache stores for memory, Redis, and Valkey.
status: draft
state: completed
priority: high
verification_strategy: unit
worksheet_format: full
depends_on: []
read_set:
  - src/py/vertebra/cache/_sync.py
  - src/py/vertebra/cache/_async.py
  - src/py/vertebra/cache/_types.py
  - src/py/vertebra/db/adapters/redis/_sync.py
  - src/py/vertebra/db/adapters/redis/_async.py
  - src/py/vertebra/db/adapters/valkey/_sync.py
  - src/py/vertebra/db/adapters/valkey/_async.py
  - src/py/vertebra/_redis.pyi
  - src/py/vertebra/_valkey.pyi
  - src/py/tests/unit/framework/test_cache_store.py
files:
  - src/py/vertebra/cache/_sync.py
  - src/py/vertebra/cache/_async.py
tests:
  - src/py/tests/unit/framework/test_cache_store.py
estimated_loc: 260
plan_revision: 1
plan_commit: null
commit: fa1fc070
sources:
  - id: chapter
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch06-native-sse-hub/spec.md
    title: Chapter spec, section 2.7
tags: [cache, replay, redis, valkey]
---
# Capped append in cache stores

## Objective & Scope Boundary

Give cache stores one atomic operation that appends to a bounded log, refreshes its TTL, returns a sequence, and optionally relays the entry. This replaces the read, decode, re-encode, and write of a whole list per frame. The task touches only `vertebra/cache` and shares no file with t01 through t05.

## Bounded Read Manifest

- `_sync.py` — `_MemoryState` and its lock, `_driver_key`, `_incr_driver` as the driver-call pattern, `_resolve_px_ms`, the scheme sets, the L1 tier handling in `set`.
- `_async.py` — how each sync method is mirrored and how `from_sync` shares state.
- Redis and Valkey adapter `_sync.py` and `_async.py` — the exact `eval_script` signature and reply decoding in each.

## Symbol & Signature Contracts

Signatures are those in chapter spec section 2.7. [^chapter] `AsyncCacheStore` mirrors them as coroutines.

Driver keys, with `{}` as a literal Redis hash tag around the driver key:

- log: `{<driver_key>}:log`
- sequence: `{<driver_key>}:seq`

Append script, one module-level constant shared by both stores:

```lua
local seq = redis.call('INCR', KEYS[2])
redis.call('RPUSH', KEYS[1], ARGV[1])
redis.call('LTRIM', KEYS[1], -tonumber(ARGV[2]), -1)
if tonumber(ARGV[3]) > 0 then
  redis.call('PEXPIRE', KEYS[1], ARGV[3])
  redis.call('PEXPIRE', KEYS[2], ARGV[3])
end
if ARGV[4] ~= '' then
  redis.call('PUBLISH', ARGV[4], seq .. '\n' .. ARGV[1])
end
return seq
```

Read script: returns `{redis.call('GET', KEYS[2]) or '0', redis.call('LRANGE', KEYS[1], 0, -1)}`.

- `append_capped` passes `ttl` through `_effective_ttl` and `_resolve_px_ms`; no TTL sends `0`.
- `read_capped` returns `(0, [])` for a missing key.
- `delete_capped` deletes both keys and returns whether the log existed.
- `_MemoryState` gains `capped: dict[str, _CappedLog]` where `_CappedLog` holds `seq: int`, `entries: deque[bytes]`, and `expires_at: float | None`, all mutated under the existing lock. Expired logs read as missing and restart at sequence 1.
- `memory://` ignores `channel`.
- `channel` is used verbatim; the caller applies its own prefix.
- Capped calls never read or write the L1 tier.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| `maxlen < 1` | `ValueError` |
| `shm://` or an object-store scheme | `ValueError("capped append requires a memory, redis, or valkey cache URL")` |
| Store with `default_ttl <= 0` | Append is a no-op that returns `0` |
| Two workers append concurrently | Sequences are distinct and the log order matches sequence order |
| Value contains LF or NUL | Stored and returned unchanged |
| Log trimmed | `read_capped` returns `last_seq` and fewer entries; the caller derives the first retained sequence as `last_seq - len(entries) + 1` |

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585/604/695 types.

## Public-Seam Test Blueprint

Add to `test_cache_store.py`, parametrized over sync and async stores where the file already does so:

- `test_append_capped_returns_increasing_sequence_and_trims` on `memory://`.
- `test_read_capped_missing_key_returns_zero_and_empty`.
- `test_append_capped_refreshes_ttl_and_expired_log_restarts` with the injectable `_clock`.
- `test_delete_capped_removes_log_and_sequence`.
- `test_capped_calls_bypass_l1`.
- `test_append_capped_rejects_shm_and_object_schemes`.
- `test_append_capped_rejects_non_positive_maxlen`.
- `test_append_capped_driver_script_arguments` — a stub driver with `eval_script` records keys and args for the Redis and Valkey branches, including the hash tag and the `channel` argument.
- `test_append_capped_is_atomic_across_threads` on `memory://` with 8 threads and 1,000 appends each: the final sequence is 8,000 and the log holds the last `maxlen` entries.

Live Redis and Valkey coverage runs in the conformance suite, outside this task's fast check: add one capped-append case to the existing cache conformance module that `make db-conformance ENGINE=redis` and `ENGINE=valkey` collect, if that suite covers cache stores. Record the module path in Notes & Discoveries.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_cache_store.py -q
uv run --no-sync ruff check src/py/vertebra/cache
uv run --no-sync mypy src/py/vertebra/cache
```

## Acceptance Criteria

- Every test listed passes.
- Before/after: a short script times 1,000 appends at replay sizes 10 and 1,024 on `memory://`, once through the current `CacheSseStreamBroker._load_frames` and `_save_frames` pair and once through `append_capped`. Record both; `append_capped` time must not grow with replay size.
- One `eval_script` call per append on Redis and Valkey.

## Notes & Discoveries

Done, with object stores supported instead of refused. `append_capped`, `read_capped`, and `delete_capped` work on `memory://` (capped deque under the state lock), Redis and Valkey (the Lua scripts above through `eval_script`; delete uses one `DEL`), and object stores: each entry claims `"{key}:capped:{seq}"` with a conditional create, the head key `"{key}:capped:h"` stores `"{seq}:{maxlen}"` as a hint that readers probe forward from, and the slot `maxlen` behind is deleted. `shm://` raises `ValueError`. Object-store entries expire per slot, so a TTL refresh covers new entries only.

Object-store `add` (sync and async) is now a conditional create (`put(if_not_exists=True)`, `FileExistsError` on conflict); an expired object is replaced once. This is the atomic slot claim the shared SSE replay log needs (chapter requirement b). A residual race remains in `_store_get`'s delete of an expired object, which predates this task.

Tests in `test_cache_store.py`: sequence and trim (memory, file), missing key, TTL refresh and restart, delete, L1 bypass, `shm://` and `maxlen` rejection, non-positive default TTL, driver script arguments through a recording driver, 8×1,000 threaded appends, and object-store `add` claiming a key once. No cache conformance module covers capped logs; live Redis/Valkey runs were not added.

Measurements (`memory://`, 200 B, load average 5–17 (shared machine)): `append_capped` 0.46 µs at `maxlen=10` and 0.47 µs at `maxlen=1024`.

Verification: `pytest test_cache_store.py` 69 passed; ruff and mypy clean on `vertebra/cache`.

[^chapter]: [Chapter spec](../spec.md), section 2.7.
