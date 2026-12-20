---
type: Task
id: "ch01:t06"
chapter_id: ch01-baseline-and-p0-safety
title: "Fix PG driver ContextVar state, RLS cancellation shield, and DatabaseRegistry locks"
description: "Isolate PostgreSQL driver tx/tenant state in ContextVar, shield AsyncTenantConnectionScope teardown, fix DatabaseRegistry AB-BA deadlock and WeakKeyDictionary loop map, and wire EPERM/:memory: defaults."
status: stable
state: completed
priority: P0
verification_strategy: regression_tdd
worksheet_format: compact
depends_on:
  - "ch01:t04"
read_set:
  - src/py/vertebra/db/adapters/postgres/driver.py
  - src/py/vertebra/db/rls.py
  - src/py/vertebra/db/registry.py
  - src/py/vertebra/extensions/sqlspec/driver/config.py
  - src/py/vertebra/utils/concurrency/__init__.py
files:
  - src/py/vertebra/db/adapters/postgres/driver.py
  - src/py/vertebra/db/rls.py
  - src/py/vertebra/db/registry.py
  - src/py/vertebra/extensions/sqlspec/driver/config.py
tests:
  - src/py/tests/unit/db/adapters/postgres/test_driver.py
  - src/py/tests/unit/db/test_rls.py
  - src/py/tests/unit/db/test_registry.py
estimated_loc: 320
plan_revision: 3
plan_commit: f9db7db3
commit: 6c28ee1e
last_verified_at: "2026-12-20T01:27:30Z"
last_verified_commit: 6c28ee1e
verification_evidence: "ruff check, mypy 4 files clean, pytest 177 + 280 passed"
claimed_by: null
claimed_at: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch01-spec
    resource: ../spec.md
    title: "Chapter 01 specification"
  - id: py-pg-driver
    resource: repo:src/py/vertebra/db/adapters/postgres/driver.py
    title: "Shared PostgreSQL driver mutable _tx_conn and _tenant_conn state"
  - id: py-db-rls
    resource: repo:src/py/vertebra/db/rls.py::AsyncTenantConnectionScope
    title: "Unshielded AsyncTenantConnectionScope.__aexit__"
  - id: py-db-registry
    resource: repo:src/py/vertebra/db/registry.py::DatabaseRegistry
    title: "DatabaseRegistry AB-BA deadlock, id(loop) key leak, and LeaseBroker fallback"
  - id: py-sqlspec-cfg
    resource: repo:src/py/vertebra/extensions/sqlspec/driver/config.py::_AdapterLifecycleMixin
    title: "SQLSpec _resolve_share_pool default for :memory: databases"
  - id: py-shield
    resource: repo:src/py/vertebra/utils/concurrency/_tasks.py::shield_cleanup
    title: "Cancellation-safe async cleanup helper"
tags:
  - python
  - postgres
  - rls
  - concurrency
  - database
  - safety
---

# Fix PG driver ContextVar state, RLS cancellation shield, and DatabaseRegistry locks

## Objective & Scope Boundary

Isolate per-task PostgreSQL transaction/tenant state on shared drivers, harden `AsyncTenantConnectionScope` teardown against `asyncio.CancelledError`, eliminate the `DatabaseRegistry` AB-BA deadlock and event-loop `id()` aliasing leak, and wire `:memory:` / restricted-SHM `LeaseBroker` fallbacks cleanly atop `ch01:t04`[^ch01-spec]. Do not alter SQLSpec replica routing or PG OTel SQL formatting (reserved for `ch05`).

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/postgres/driver.py` — `_in_transaction`, `_tx_conn`, `_tx_owns_conn`, `_tenant_conn`, `_active_client`, `_savepoint_tokens`, `_next_savepoint_token`, `_session_context` on both sync and async driver classes[^py-pg-driver].
- `src/py/vertebra/db/rls.py` — `AsyncTenantConnectionScope.__aexit__` teardown and eviction path[^py-db-rls].
- `src/py/vertebra/db/registry.py` — `get_driver`, `get_sync_driver`, `_get_or_create_shared`, `get_shared_driver`, and `_resolve_default_broker`[^py-db-registry].
- `src/py/vertebra/extensions/sqlspec/driver/config.py` — `_resolve_share_pool` handling for `:memory:` databases[^py-sqlspec-cfg].
- `src/py/vertebra/utils/concurrency/__init__.py` — `shield_cleanup` export[^py-shield].

## Contracts & Edge Cases

1. **PostgreSQL driver `ContextVar` tx & tenant state (`src/py/vertebra/db/adapters/postgres/driver.py::AsyncPostgreSQLDriver`)**:
   - Introduce a lightweight per-task state container (`_PGSessionState` with `__slots__`) stored in a per-driver-instance `ContextVar[_PGSessionState | None]` (lazily initialized on first mutation/scope entry, so read-only queries with no active tx or tenant scope pay zero allocation)[^py-pg-driver].
   - Route `_in_transaction`, `_tx_conn`, `_tx_owns_conn`, `_tenant_conn`, `_active_client`, `_savepoint_tokens`, `_next_savepoint_token`, and `_session_context` reads/writes through the active task's `_PGSessionState` (preserving property descriptors so existing internal/external attribute reads like `driver.in_transaction` work identically).
   - Two concurrent `asyncio.Task`s sharing one `AsyncPostgreSQLDriver` must never see each other's `_tx_conn`, `_tenant_conn`, savepoints, or `_session_context`.
   - On `close()`/`aclose()`, clear the current context's state cleanly without mutating unrelated contexts.
2. **`AsyncTenantConnectionScope` `shield_cleanup` (`src/py/vertebra/db/rls.py::AsyncTenantConnectionScope.__aexit__`)**:
   - Import `shield_cleanup` from `vertebra.utils.concurrency`[^py-shield].
   - In `AsyncTenantConnectionScope.__aexit__`, execute `await shield_cleanup(self._driver.exit_tenant_scope(self._config))`; if that raises any `BaseException`, execute `await shield_cleanup(self._driver.evict_connection())` inside `suppress(Exception)` before re-raising (`raise reset_exc from exc_val` when `exc_val is not None`)[^py-db-rls].
   - Ensure `CancelledError` raised during normal body execution still resets or physically evicts the connection before propagating `CancelledError`.
3. **`DatabaseRegistry` deadlock, `WeakKeyDictionary`, and `EPERM`/`:memory:` wiring (`src/py/vertebra/db/registry.py::DatabaseRegistry`, `src/py/vertebra/extensions/sqlspec/driver/config.py::_AdapterLifecycleMixin._resolve_share_pool`)**:
   - **AB-BA deadlock fix**: Never hold `self._lock` while invoking `_build_async_driver(config)` or `_build_sync_driver(config)` in `DatabaseRegistry.get_driver` and `DatabaseRegistry.get_sync_driver`. Resolve `target` and `config` under `self._lock`, release `self._lock`, and build via `_get_or_create_shared` so lock acquisition order is strictly `key_lock` -> `self._lock` everywhere[^py-db-registry].
   - **Loop map fix**: Replace `loop_id = id(asyncio.get_running_loop())` keys in `DatabaseRegistry._shared_async_drivers` with a `weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[tuple[Any, ...], AnyDatabaseDriver]]` (plus a dedicated fallback dict when no loop is running) and store per-loop key locks inside a matching weak-keyed map so GC'd event loops automatically evict stale drivers and locks.
   - **`EPERM` & `:memory:` fallback**: Verify `DatabaseRegistry._resolve_default_broker` cleanly returns the in-process `LeaseBroker` from `ch01:t04` when `open_or_create_named` raises `PermissionError`/`OSError`, and update `src/py/vertebra/extensions/sqlspec/driver/config.py::_AdapterLifecycleMixin._resolve_share_pool` so `:memory:` / `file::memory:` targets default to `share_pool=False` unless the caller explicitly passed `share_pool=True`[^py-sqlspec-cfg].

## Test Matrix

| Defect / Area | Test File | Assertion |
|---|---|---|
| Concurrent PG tx & tenant isolation | `src/py/tests/unit/db/adapters/postgres/test_driver.py` | Two concurrent tasks sharing one `AsyncPostgreSQLDriver` enter distinct tenant scopes and transactions simultaneously; neither task observes the other's connection or `in_transaction` flag. |
| Cancelled `AsyncTenantConnectionScope` | `src/py/tests/unit/db/test_rls.py` | Cancelling a task inside `async with AsyncTenantConnectionScope(...)` awaits `exit_tenant_scope` to completion via `shield_cleanup` (and calls `evict_connection` if reset fails) before propagating `CancelledError`. |
| Registry AB-BA deadlock & loop GC | `src/py/tests/unit/db/test_registry.py` | Concurrent threads calling `get_driver` (CloudSQL/AlloyDB) and `get_dialer`/`get_shared_driver` complete under barrier with zero deadlock; closing and GC'ing an event loop evicts its shared driver entry instead of aliasing a new loop. |
| `:memory:` & `EPERM` fallback | `src/py/tests/unit/db/test_registry.py` | Simulated `PermissionError` in `open_or_create_named` succeeds via in-process `LeaseBroker`; `:memory:` configs resolve `share_pool=False` by default while explicit `share_pool=True` is honored. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres/driver.py src/py/vertebra/db/rls.py src/py/vertebra/db/registry.py src/py/vertebra/extensions/sqlspec/driver/config.py
uv run --no-sync mypy src/py/vertebra/db/adapters/postgres/driver.py src/py/vertebra/db/rls.py src/py/vertebra/db/registry.py src/py/vertebra/extensions/sqlspec/driver/config.py
uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_driver.py src/py/tests/unit/db/test_rls.py src/py/tests/unit/db/test_registry.py -q --tb=short
```

## Acceptance Criteria

- [ ] Shared PostgreSQL drivers isolate `_tx_conn`, `_tenant_conn`, `_in_transaction`, `_savepoint_tokens`, and `_session_context` per `ContextVar` task context.
- [ ] `AsyncTenantConnectionScope.__aexit__` shields both `exit_tenant_scope` and fallback `evict_connection` against `CancelledError`.
- [ ] `DatabaseRegistry` enforces single lock ordering (`key_lock` -> `_lock`), uses `WeakKeyDictionary` for loop-sharded async drivers, and handles restricted-SHM `EPERM` cleanly.
- [ ] `:memory:` SQLSpec configs default `share_pool=False` unless explicitly enabled.

[^ch01-spec]: `../spec.md`
[^py-pg-driver]: `src/py/vertebra/db/adapters/postgres/driver.py`
[^py-db-rls]: `src/py/vertebra/db/rls.py::AsyncTenantConnectionScope`
[^py-db-registry]: `src/py/vertebra/db/registry.py::DatabaseRegistry`
[^py-sqlspec-cfg]: `src/py/vertebra/extensions/sqlspec/driver/config.py::_AdapterLifecycleMixin`
[^py-shield]: `src/py/vertebra/utils/concurrency/_tasks.py::shield_cleanup`
