---
type: Task
id: "ch04:t05"
chapter_id: ch04-postgres-and-oracle
title: "Fix Postgres LISTEN readiness signaling and pooled cursor leases (#457)"
description: "Ensure AsyncPostgresNotificationSource.subscribe and SyncPostgresNotificationSource.subscribe wait for active LISTEN confirmation rather than returning early mid-dial, and track checkout leases when opening cursors."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch04:t01"
read_set:
  - "src/py/vertebra/db/adapters/postgres/notify.py:233-266"
  - "src/py/vertebra/db/adapters/postgres/notify.py:412-450"
  - "src/py/vertebra/db/adapters/postgres/driver.py:555-569"
  - "src/py/vertebra/db/adapters/postgres/driver.py:1015-1035"
  - "src/py/vertebra/db/adapters/postgres/driver.py:1513-1527"
  - "src/py/vertebra/db/adapters/postgres/driver.py:2015-2035"
  - "src/py/vertebra/db/driver/_common.py:215-265"
  - "src/py/tests/unit/db/adapters/postgres/test_notify.py:449-526"
files:
  - src/py/vertebra/db/adapters/postgres/notify.py
  - src/py/vertebra/db/adapters/postgres/driver.py
tests:
  - src/py/tests/unit/db/adapters/postgres/test_notify.py
  - src/py/tests/unit/db/adapters/postgres/test_driver.py
  - src/py/tests/unit/db/adapters/postgres/test_adapters.py
estimated_loc: 120
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: pg-notify-sub
    resource: repo:src/py/vertebra/db/adapters/postgres/notify.py::AsyncPostgresNotificationSource.subscribe
    title: "Async and sync LISTEN/NOTIFY subscribe readiness"
  - id: pg-driver-cursor
    resource: repo:src/py/vertebra/db/adapters/postgres/driver.py::SyncPostgreSQLDriver.cursor
    title: "Postgres driver cursor() lease acquisition"
tags:
  - postgres
  - listen-notify
  - leases
completed_at: 2026-12-16T01:37:17Z
blocked_reason: null
---

# Task ch04:t05 — Fix Postgres LISTEN readiness signaling and pooled cursor leases (#457)

## Objective & Scope Boundary

Fix the two Python-layer runtime edge cases in GitHub issue `#457`. Wait for active `LISTEN` confirmation in `notify.py`[^pg-notify-sub] when `subscribe()` races with listener startup or reconnect. Manage cursor checkout leases in `driver.py`[^pg-driver-cursor] when a broker lease policy is active. Companion Rust reset detection and token cache monotonic clock work live in `ch04:t06`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/postgres/notify.py:233-266` (`AsyncPostgresNotificationSource.subscribe`)
- `src/py/vertebra/db/adapters/postgres/notify.py:412-450` (`SyncPostgresNotificationSource.subscribe`)
- `src/py/vertebra/db/adapters/postgres/driver.py:555-569` (`SyncPostgreSQLDriver.cursor`) and `1015-1035` (`_acquire_pool_client`)
- `src/py/vertebra/db/adapters/postgres/driver.py:1513-1527` (`AsyncPostgreSQLDriver.cursor`) and `2015-2035` (`_acquire_pool_client`)
- `src/py/vertebra/db/driver/_common.py:215-265` (`_acquire_broker_lease`, `_acquire_broker_lease_async`)
- `src/py/tests/unit/db/adapters/postgres/test_notify.py:449-526`

## Contracts & Edge Cases

- In `AsyncPostgresNotificationSource.subscribe()` and `SyncPostgresNotificationSource.subscribe()`:
  - Do not return early while `_listening` is `True` and `_listener` is `None` or closed (mid-dial or reconnect); instead wait on a readiness `asyncio.Event` / `threading.Event` signaled once the listener opens and issues `LISTEN` (or re-raise any startup/close failure if closed while waiting).
  - Once `_listener` is open and not closed, await/call `listener.subscribe(validated)` before returning so callers never race `NOTIFY` immediately after `subscribe()`.
- In `SyncPostgreSQLDriver.cursor()` and `AsyncPostgreSQLDriver.cursor()`:
  - Scope cursor checkout leases to unpinned pooled cursors only (`self._tx_conn is None` and `self._tenant_conn is None`). Pinned `_tx_conn` and `_tenant_conn` sessions already hold a checkout lease from `_acquire_pool_client()`, so acquiring another lease in `cursor()` would double-lease and deadlock `pool_size=1`.
  - Preserve zero-I/O native `SyncPostgresCursor` / `AsyncPostgresCursor` return when `_lease_at_checkout` is `False` (and preserve `InterfaceError` when `lazy_begin=True` on an unpinned pooled driver).
  - For unpinned pooled `SyncPostgreSQLDriver.cursor()` when `_lease_at_checkout` is `True`: acquire a checkout lease via `_acquire_broker_lease()` and release it on cursor `close()` / `__exit__` / weakref finalizer so early exits or errors never leak broker permits.
  - `AsyncPostgreSQLDriver.cursor()` is synchronous (`def cursor(...) -> AsyncPostgresCursor`), while `_acquire_broker_lease_async()` is `async def` and `_acquire_broker_lease()` raises `InterfaceError` on async transports. For unpinned pooled async cursors when `_lease_at_checkout` is `True`, defer `await self._acquire_broker_lease_async()` to async execution (`execute`, `executemany`, `callproc`, or `__aenter__`) and release in `finally` / `aclose()` / `close()` / `__aexit__` without blocking the event loop. Do not add generic Python cursor wrappers when `_lease_at_checkout` is `False`.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/postgres/test_notify.py` with tests proving concurrent `subscribe()` during active `listen()` startup/reconnect waits until `LISTEN` registration completes before returning (both sync and async).
- Extend `src/py/tests/unit/db/adapters/postgres/test_driver.py` with `@pytest.mark.parametrize` tests verifying unpinned pooled cursor checkout leases are acquired and released on normal exit and exception (synchronously for sync; deferred to async execution or `__aenter__` for async). Verify pinned `_tx_conn` and `_tenant_conn` cursors do not double-lease on `pool_size=1`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres/notify.py src/py/vertebra/db/adapters/postgres/driver.py src/py/tests/unit/db/adapters/postgres/test_notify.py src/py/tests/unit/db/adapters/postgres/test_driver.py && uv run --no-sync mypy src/py/vertebra/db/adapters/postgres/notify.py src/py/vertebra/db/adapters/postgres/driver.py src/py/tests/unit/db/adapters/postgres/test_notify.py src/py/tests/unit/db/adapters/postgres/test_driver.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_notify.py src/py/tests/unit/db/adapters/postgres/test_driver.py -q --tb=short
```

## Acceptance Criteria

- Python halves of `#457` pass: `subscribe()` waits for `LISTEN` readiness and cursor checkout leases release cleanly on early exit or error.
- `ruff`, `mypy`, `test_notify.py`, and `test_driver.py` pass with zero errors.

## Notes & Discoveries

- `src/py/tests/unit/db/adapters/postgres/test_adapters.py::test_cursor_method_session_and_lazy_begin_contracts` (outside `ch04:t05` declared `tests:`) still asserts `len(broker.acquire_calls) == 0` for unpinned pooled `drv.cursor()` with a broker attached and will need updating when chapter-wide tests run.
- `AsyncPostgresCursor` and `SyncPostgresCursor` stubs in `src/py/vertebra/_postgres.pyi` (outside `ch04:t05` declared `files:`) do not declare `__enter__`/`__exit__`/`__aenter__`/`__aexit__`; leased wrappers implement context manager protocols at runtime and callers typed against `_postgres.pyi` use `close()` or untyped context entry unless stubs are updated separately.
