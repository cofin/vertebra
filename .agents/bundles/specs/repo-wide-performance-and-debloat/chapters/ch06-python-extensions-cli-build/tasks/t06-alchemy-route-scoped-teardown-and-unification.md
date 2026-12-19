---
type: Task
id: "ch06:t06"
chapter_id: ch06-python-extensions-cli-build
title: "Migrate AlchemyPlugin to ADR-011 teardown and unify Alchemy pairs"
description: "Move AlchemyPlugin off app-global before_send lock to ADR-011 route-scoped teardown via route_requires_session_teardown and di_context.add_teardown, cache create_session_maker(), fix async event-loop blocking, fast-path codecs, and unify Sync/Async pairs (-1,100 to -1,400 LOC)."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch01:t07"
  - "ch04:t04"
  - "ch06:t05"
read_set:
  - src/py/vertebra/extensions/alchemy/native.py
  - src/py/vertebra/extensions/alchemy/cache.py
  - src/py/vertebra/extensions/alchemy/broker.py
  - src/py/vertebra/extensions/alchemy/storage.py
  - src/py/vertebra/extensions/alchemy/config.py
  - src/py/vertebra/extensions/alchemy/plugin.py
  - src/py/vertebra/extensions/alchemy/providers.py
  - src/py/vertebra/extensions/broker/transport.py
  - src/py/vertebra/extensions/sqlspec/native.py
  - src/py/vertebra/server/dispatch/handlers.py
files:
  - src/py/vertebra/extensions/alchemy/native.py
  - src/py/vertebra/extensions/alchemy/cache.py
  - src/py/vertebra/extensions/alchemy/broker.py
  - src/py/vertebra/extensions/alchemy/storage.py
  - src/py/vertebra/extensions/alchemy/config.py
  - src/py/vertebra/extensions/alchemy/plugin.py
  - src/py/vertebra/extensions/alchemy/providers.py
tests:
  - src/py/tests/unit/extensions/alchemy/test_native_alchemy_plugin.py
  - src/py/tests/unit/extensions/alchemy/test_cache.py
  - src/py/tests/unit/extensions/alchemy/test_storage.py
  - src/py/tests/unit/extensions/alchemy/test_exports.py
estimated_loc: 480
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:59:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch06-spec
    resource: ../spec.md
    title: "Chapter 06 specification"
  - id: alchemy-native
    resource: repo:src/py/vertebra/extensions/alchemy/native.py
    title: "AlchemyPlugin global before_send lock and per-request create_session_maker"
  - id: alchemy-cache
    resource: repo:src/py/vertebra/extensions/alchemy/cache.py
    title: "Alchemy cache 13-branch primitive encoding and uncached sa_inspect"
  - id: alchemy-broker
    resource: repo:src/py/vertebra/extensions/alchemy/broker.py
    title: "AsyncSessionBroker event-loop blocking and metrics() snapshot in in_use"
  - id: alchemy-storage
    resource: repo:src/py/vertebra/extensions/alchemy/storage.py
    title: "ObjectStoreBackend.save_object_async blocking local file stat and read on event loop"
tags:
  - alchemy
  - sqlalchemy
  - fastpath
  - async
  - debloat
---

# ch06:t06 — Alchemy ADR-011 Teardown & Unification

## Objective & Scope Boundary

Build atop `ch01:t07`'s `finally` leak fix in `alchemy/native.py` to migrate `AlchemyPlugin` to ADR-011 route-scoped teardown, eliminate event-loop blocking in `alchemy/broker.py` and `alchemy/storage.py`, fast-path `alchemy/cache.py`, and unify Sync/Async pairs for `-1,100` to `-1,400` LOC (`20-25%`)[^ch06-spec].

## Bounded Read Manifest

- `src/py/vertebra/extensions/alchemy/{native,cache,broker,storage,config,plugin,providers}.py`
- `src/py/vertebra/extensions/broker/transport.py` (`active_lease_count` contract from `ch06:t05`).
- `src/py/vertebra/extensions/sqlspec/native.py` and `src/py/vertebra/server/dispatch/handlers.py::_route_captures_response_status` — Reference ADR-011 `route_requires_session_teardown` and `di_context.add_teardown` contracts (`ch04:t04`).

## Contracts & Edge Cases

1. **ADR-011 route-scoped teardown & cached sessionmaker (`src/py/vertebra/extensions/alchemy/native.py`)**:
   - Remove app-global `before_send` and `after_exception` registrations, `self._lock`, and `self._active_sessions` buckets so non-DB routes retain native batch fastpaths[^alchemy-native].
   - Implement `AlchemyPlugin.route_requires_session_teardown(self, registry, direct_keys, *, has_di_context=False) -> bool` mirroring `SQLSpecPlugin.route_requires_session_teardown`, queried by `ch04:t04`'s multi-plugin `src/py/vertebra/server/dispatch/handlers.py::_route_captures_response_status` so routes depending on any Alchemy session key (or context-aware subgraphs) capture `di_context.response_status`.
   - Wire request-scoped session teardown via `di_context.add_teardown(handle.aclose, is_async=True)` / `di_context.add_teardown(handle.close)` matching `SQLSpecPlugin`, finalizing sessions using `di_context.response_status` and `cfg.should_commit(status)` (always rolling back and closing on exceptions and `CancelledError`, preserving `ch01:t07`'s leak-free guarantee).
   - Update internal hook assertions in `src/py/tests/unit/extensions/alchemy/test_native_alchemy_plugin.py` (which currently inspect `_active_sessions` and `_before_send`) to verify `route_requires_session_teardown`, `di_context.add_teardown` lifecycle, empty `app.before_send`, and leak-free commit/rollback/close semantics.
   - Cache `cfg.create_session_maker()` per config (lazy resolve + cache invalidated if `cfg.session_maker` changes) instead of rebuilding it on every request[^alchemy-native].
2. **Non-blocking `AsyncSessionBroker` & zero-alloc `in_use` (`alchemy/broker.py`)**:
   - Read `self.transport.active_lease_count` from `ch06:t05` in `_BaseSessionBroker.in_use` instead of allocating `self.transport.metrics()`[^alchemy-broker].
   - Offload blocking `SyncBrokerTransport.acquire` / `SyncBrokerLeaseSource.acquire` and sync `session.rollback()`/`session.close()` inside `AsyncSessionBroker` via `run_sync` so the event loop never stalls[^alchemy-broker].
3. **Non-blocking `ObjectStoreBackend` async reads (`alchemy/storage.py`)**:
   - Offload `Path.stat()`, `Path.read_bytes()`, `_iter_path_chunks_async` file reads, and synchronous `reader()` calls inside `save_object_async` / `_iter_async_data` via `run_sync`[^alchemy-storage].
4. **Fast-path cache codecs (`alchemy/cache.py`)**:
   - Guard `_encode_msgpack_column_value` and `_encode_column_value` with `if type(value) in _PRIMITIVE_TYPES: return value` (`str`, `int`, `float`, `bool`, `bytes`, `None`) to bypass 13 `isinstance` checks on scalar columns[^alchemy-cache].
   - In `msgspec_model_deserializer`, reuse cached `_mapped_model_columns(schema_type)` instead of calling `sa_inspect(schema_type, raiseerr=False)` per call, and avoid rebuilding `{str(k): v}` when keys are already `str`[^alchemy-cache].
5. **Sync/Async unification (`-1,100` to `-1,400` LOC)**: Factor shared base logic across `SyncCacheRegion`/`AsyncCacheRegion`, `SyncAlchemyConfig`/`AsyncAlchemyConfig`, `plugin.py`, and `providers.py` while keeping every public class and typed signature unchanged.

## Test Matrix

| Scenario | Assertion |
|---|---|
| `AlchemyPlugin` attached to `Vertebra` app with non-DB health route & DB route | `app.before_send` remains empty (native batch fastpath preserved); `route_requires_session_teardown` returns `False` for health route and `True` for DB route; `di_context.add_teardown` commits on 2xx and rolls back on 5xx / exception / `CancelledError`; updated `test_native_alchemy_plugin.py` assertions replace `_active_sessions`/`_before_send` probes |
| Repeated DB requests under `AlchemyPlugin` | `cfg.create_session_maker()` called once per config lifecycle, not per request |
| `AsyncSessionBroker` wrapping `SyncBrokerTransport` under concurrent asyncio tasks | Event loop stays responsive while waiting on exhausted pool; `in_use` returns count without calling `metrics()` |
| `ObjectStoreBackend.save_object_async(file_obj, Path(...))` | Runs file I/O off the event loop via `run_sync` and populates `size`/`etag` |
| `msgspec_model_serializer` / `msgspec_model_deserializer` roundtrip | Primitive fast-path produces byte-identical msgpack/JSON and skips repeat `sa_inspect` calls |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/alchemy
uv run --no-sync mypy src/py/vertebra/extensions/alchemy
uv run --no-sync pytest src/py/tests/unit/extensions/alchemy/test_native_alchemy_plugin.py src/py/tests/unit/extensions/alchemy/test_cache.py src/py/tests/unit/extensions/alchemy/test_storage.py src/py/tests/unit/extensions/alchemy/test_exports.py -q --tb=short
```

## Acceptance Criteria

- [ ] `AlchemyPlugin` implements `route_requires_session_teardown`, wires session teardown via `di_context.add_teardown` matching `SQLSpecPlugin` with zero app-global `before_send` lock, caches sessionmakers, and updates `test_native_alchemy_plugin.py` internal hook assertions (`_active_sessions`, `_before_send`).
- [ ] `alchemy/broker.py` and `alchemy/storage.py` never block the asyncio event loop on sync transport or disk I/O.
- [ ] `alchemy/cache.py` fast-paths primitive values and caches mapped-class inspection.
- [ ] Net LOC in `extensions/alchemy/` drops by `1,100-1,400` lines (`20-25%`) with all Alchemy tests passing.

[^ch06-spec]: `../spec.md`
[^alchemy-native]: `src/py/vertebra/extensions/alchemy/native.py`
[^alchemy-cache]: `src/py/vertebra/extensions/alchemy/cache.py`
[^alchemy-broker]: `src/py/vertebra/extensions/alchemy/broker.py`
[^alchemy-storage]: `src/py/vertebra/extensions/alchemy/storage.py`
