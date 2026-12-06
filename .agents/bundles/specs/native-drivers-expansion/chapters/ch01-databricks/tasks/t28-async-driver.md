---
type: Task
id: "ch01-databricks:t28"
chapter_id: ch01-databricks
title: "Implement AsyncDatabricksDriver"
description: "Add AsyncDatabricksDriver awaiting the native single-call methods, with async cursors, ArrowCursor handoff, async checkout leases, and clean task cancellation."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t26"
read_set:
  - "src/py/vertebra/db/driver/_async.py:29-55"
  - "src/py/vertebra/db/driver/_common.py:246-258"
  - "src/py/vertebra/db/adapters/bigquery/_async.py:50-179"
  - "src/py/vertebra/db/adapters/databricks/core.py:1-80"
files:
  - src/py/vertebra/db/adapters/databricks/_async.py
tests:
  - src/py/tests/unit/db/test_databricks_async_driver.py
estimated_loc: 300
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: driver-async
    resource: src/py/vertebra/db/driver/_async.py
    title: "AsyncDatabaseDriver base contract"
  - id: driver-common
    resource: src/py/vertebra/db/driver/_common.py::CommonDriverMixin
    title: "Async checkout broker lease helper"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Checkout broker leases and native cursor contract"
tags:
  - databricks
  - driver
  - async
  - python
---

# Implement AsyncDatabricksDriver

## Objective & Scope Boundary

Add `src/py/vertebra/db/adapters/databricks/_async.py` with `AsyncDatabricksDriver`, `AsyncDatabricksClientProtocol`, and `AsyncDatabricksCursorProtocol` (`REQ-03`, `REQ-14`).

`_sync.py`, `driver.py`, and `__init__.py` are out of scope.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_async.py:29-55` — `AsyncDatabaseDriver` lifecycle.
- `src/py/vertebra/db/driver/_common.py:246-258` — `_attach_checkout_lease_async`.
- `src/py/vertebra/db/adapters/bigquery/_async.py:50-179` — Async protocols and driver header.
- `src/py/vertebra/db/adapters/databricks/core.py:1-80` — `create_async_rust_client`, `encode_parameters_json`.

## Contracts & Edge Cases

- `class AsyncDatabricksDriver(AsyncDatabaseDriver[DatabricksConfig])` with `dialect_tag = DATABRICKS_DIALECT_TAG` and `__slots__ = ("_client",)`.
- `async _ensure_client()` raises `InterfaceError` after close, creates the client lazily, and awaits `_attach_checkout_lease_async(client)` when a broker is present.
- `async close()` awaits `client.close()` (handles a sync return with `inspect.isawaitable`), clears `_client`, and is idempotent.
- `async cursor(*, lazy_begin=False)` returns the native `AsyncDatabricksCursor`.
- `execute`, `execute_dml`, `execute_with_description`, `fetch_rows`, `fetch_dicts`, `fetch_value`, `select_to_arrow`, and `cancel` mirror `t27` with `await`.
- Tests use `@pytest.mark.anyio`, never `pytest-asyncio`.
- Google-style docstrings and no inline `#` comments.

## Test Matrix

Tests use an async fake client.

| Case | Expected Result |
| --- | --- |
| `async with driver:` and double `await close()` | Client closed once; query after close raises `InterfaceError` |
| Each query method | Awaits the fake with encoded `parameters_json` |
| `await cursor()` | `async for row in cur` yields fake rows |
| Broker present | Lease attached through the async helper |
| Task cancelled during a slow fake `fetch_rows` | `CancelledError` propagates; the event loop does not hang |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_databricks_async_driver.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/databricks/_async.py src/py/tests/unit/db/test_databricks_async_driver.py
uv run --no-sync mypy src/py/vertebra/db/adapters/databricks/_async.py
```

## Acceptance Criteria

- `AsyncDatabricksDriver` mirrors `SyncDatabricksDriver` without blocking the event loop.
- `pytest`, `ruff check`, and `mypy` exit `0`.

[^driver-async]: `src/py/vertebra/db/driver/_async.py` — `AsyncDatabaseDriver` base contract.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::CommonDriverMixin` — Async checkout lease helper.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Lease and cursor rules.
