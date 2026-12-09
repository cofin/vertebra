---
type: Task
id: "ch01-naming-sweep:t08"
chapter_id: ch01-naming-sweep
title: "Rename shared cache, shared queue, and async RESP stream backends"
description: "Update cache and queue modules to use SharedCache and SharedQueue from t01, rename SHM* queue/cache backends to Shared*, rename RESP stream adapters to Async*, and sync Litestar/FastAPI/Starlette queue exports."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: characterization
depends_on:
  - "ch01-naming-sweep:t01"
  - "ch01-naming-sweep:t15"
read_set:
  - "src/py/vertebra/cache/_backends.py:1-60"
  - "src/py/vertebra/cache/_sync.py:1-50"
  - "src/py/vertebra/cache/_async.py:1-50"
  - "src/py/vertebra/framework/queues/__init__.py:15-40"
  - "src/py/vertebra/framework/queues/__init__.py:140-240"
  - "src/py/vertebra/framework/queues/backends.py:35-70"
  - "src/py/vertebra/framework/queues/service.py:1510-1530"
  - "src/py/vertebra/framework/queues/_resp.py:1-60"
  - "src/py/vertebra/framework/queues/redis.py:1-60"
  - "src/py/vertebra/framework/queues/valkey.py:1-60"
  - "src/py/vertebra/extensions/litestar/queues/shm_backend.py:60-115"
  - "src/py/vertebra/extensions/litestar/queues/shm_backend.py:1565-1604"
  - "src/py/vertebra/extensions/litestar/queues/config.py:150-175"
  - "src/py/vertebra/extensions/litestar/__init__.py:180-289"
  - "src/py/vertebra/extensions/fastapi/__init__.py:65-280"
  - "src/py/vertebra/extensions/starlette/__init__.py:60-305"
files:
  - src/py/vertebra/cache/_backends.py
  - src/py/vertebra/cache/_sync.py
  - src/py/vertebra/cache/_async.py
  - src/py/vertebra/framework/queues/__init__.py
  - src/py/vertebra/framework/queues/_resp.py
  - src/py/vertebra/framework/queues/backends.py
  - src/py/vertebra/framework/queues/redis.py
  - src/py/vertebra/framework/queues/service.py
  - src/py/vertebra/framework/queues/valkey.py
  - src/py/vertebra/extensions/litestar/__init__.py
  - src/py/vertebra/extensions/litestar/queues/__init__.py
  - src/py/vertebra/extensions/litestar/queues/backend.py
  - src/py/vertebra/extensions/litestar/queues/config.py
  - src/py/vertebra/extensions/litestar/queues/shm_backend.py
  - src/py/vertebra/extensions/fastapi/__init__.py
  - src/py/vertebra/extensions/fastapi/queues.py
  - src/py/vertebra/extensions/starlette/__init__.py
  - src/py/vertebra/extensions/starlette/queues.py
tests:
  - src/py/tests/unit/cache/test_cache.py
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/framework/test_queue_plugin.py
  - src/py/tests/unit/extensions/litestar/test_queues.py
estimated_loc: 165
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-cache-backends
    resource: src/py/vertebra/cache/_backends.py
    title: "Shared cache backend implementations"
  - id: src-queues-backends
    resource: src/py/vertebra/framework/queues/backends.py
    title: "Framework queue backends"
  - id: src-litestar-shm
    resource: src/py/vertebra/extensions/litestar/queues/shm_backend.py
    title: "Litestar shared queue and execution backends"
tags:
  - naming
  - python
  - cache
  - queues
---

# Task t08 — Rename shared cache, shared queue, and async RESP stream backends

## Objective & Scope Boundary

Update Python cache and queue backends to use `SharedCache` and `SharedQueue` from `t01` [^src-cache-backends] [^src-queues-backends] (note `t01` already updated `ShmCache` in `cache/_sync.py`). Rename all `SHM*`/`Shm*` backend classes and `HostBindingSpec` entries to `Shared*` [^src-litestar-shm], and add explicit `Async` symmetry to RESP stream adapters with zero aliases. Update `SharedQueueBackend` re-exports in Litestar, FastAPI, and Starlette `__init__.py` modules while leaving `Msgspec*` and `FastPath` exports for `t20` and `t21`.

## Bounded Read Manifest

- `src/py/vertebra/cache/{_backends,_sync,_async}.py` — `ShmCache`, `_BaseShmBackend`, `_SyncShmBackend`, `_AsyncShmBackend`.
- `src/py/vertebra/framework/queues/{__init__,backends,service,_resp,redis,valkey}.py` — `ShmQueueRing`, `SHMQueueBackend`, backend registry string at `service.py:1518`, and RESP stream adapter classes.
- `src/py/vertebra/extensions/litestar/queues/{__init__,backend,config,shm_backend}.py` — `SHMQueueBackend`, `SHMQueueBackendConfig`, `SHMExecutionBackend`, `_SHMQueueBackendImpl`, `_SHMExecutionBackendImpl`, `HostBindingSpec` map, and `config.py:162` string path.
- `src/py/vertebra/extensions/{litestar,fastapi,starlette}/__init__.py` and `{fastapi,starlette}/queues.py` — queue backend re-exports.

## Contracts & Edge Cases

- Rename cache classes:
  - `ShmCache` import -> `SharedCache`
  - `_BaseShmBackend` -> `_BaseSharedBackend`
  - `_SyncShmBackend` -> `_SyncSharedBackend`
  - `_AsyncShmBackend` -> `_AsyncSharedBackend`
- Rename framework and Litestar queue classes:
  - `ShmQueueRing` import -> `SharedQueue`
  - `SHMQueueBackend` -> `SharedQueueBackend`
  - `SHMQueueBackendConfig` -> `SharedQueueBackendConfig`
  - `SHMExecutionBackend` -> `SharedExecutionBackend`
  - `_SHMQueueBackendImpl` -> `_SharedQueueBackendImpl`
  - `_SHMExecutionBackendImpl` -> `_SharedExecutionBackendImpl`
- Update reflection and string paths:
  - `src/py/vertebra/framework/queues/service.py:1518`: `"shm": "vertebra.framework.queues.backends.SharedQueueBackend"`.
  - `src/py/vertebra/extensions/litestar/queues/config.py:162`: `execution_backend="vertebra.extensions.litestar.queues.backend.SharedExecutionBackend"`.
  - `src/py/vertebra/extensions/litestar/queues/shm_backend.py`: update `HostBindingSpec` dictionary keys (`"SharedQueueBackend"`, `"SharedExecutionBackend"`), `cast(...)` strings, and `__getattr__("SharedQueueBackend")` calls at lines `98`, `1583`, `1591`, `1604`.
- Rename RESP stream adapters:
  - `_BaseRESPStreamAdapter` -> `_BaseAsyncRESPStreamAdapter`
  - `_RedisStreamAdapter` -> `_AsyncRedisStreamAdapter`
  - `_ValkeyStreamAdapter` -> `_AsyncValkeyStreamAdapter`
- Keep `extensions/{litestar,fastapi,starlette}/__init__.py` `__all__` tuples sorted alphabetically.

## Test Matrix

- Cache shared-memory tests (`test_cache.py`).
- Framework queue backend, channel, and plugin tests (`test_queue_backends_and_channels.py`, `test_queue_plugin.py`).
- Litestar queue backend and execution tests (`extensions/litestar/test_queues.py`).

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/cache/test_cache.py src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/framework/test_queue_plugin.py src/py/tests/unit/extensions/litestar/test_queues.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/cache/ src/py/vertebra/framework/queues/ src/py/vertebra/extensions/litestar/queues/ src/py/vertebra/extensions/fastapi/queues.py src/py/vertebra/extensions/starlette/queues.py
```

## Acceptance Criteria

- Zero occurrences of `ShmCache`, `ShmQueueRing`, `SHMQueueBackend*`, `SHMExecutionBackend`, `_SHM*`, `_BaseShmBackend`, `_SyncShmBackend`, `_AsyncShmBackend`, or old RESP adapter names remain in owned files.
- Dynamic queue backend resolution for `"shm"` resolves `SharedQueueBackend` without error.
- All verification commands exit `0`.

[^src-cache-backends]: `src/py/vertebra/cache/_backends.py` — Shared cache backend implementations.
[^src-queues-backends]: `src/py/vertebra/framework/queues/backends.py` — Framework queue backends.
[^src-litestar-shm]: `src/py/vertebra/extensions/litestar/queues/shm_backend.py` — Litestar shared queue and execution backends.
