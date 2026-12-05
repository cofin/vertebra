---
type: Task
id: "ch01-databricks:t16"
chapter_id: ch01-databricks
title: "Implement AsyncDatabricksDriver and unit tests"
description: "Add AsyncDatabricksDriver subclassing AsyncDatabaseDriver with awaitable single-call methods, async native cursors, ArrowCursor handoff, and async checkout leases."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t14"
read_set:
  - "src/py/vertebra/db/driver/_async.py:29-55"
  - "src/py/vertebra/db/driver/_common.py:246-258"
  - "src/py/vertebra/db/adapters/databricks/core.py:1-80"
files:
  - src/py/vertebra/db/adapters/databricks/_async.py
tests:
  - src/py/tests/unit/db/test_databricks_async_driver.py
estimated_loc: 210
plan_revision: 2
plan_commit: 1e737c47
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

# Implement AsyncDatabricksDriver and unit tests

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/databricks/_async.py` implementing `AsyncDatabricksDriver`, `AsyncDatabricksClientProtocol`, and `AsyncDatabricksCursorProtocol`, paired with `@pytest.mark.anyio` unit tests in `src/py/tests/unit/db/test_databricks_async_driver.py` (`REQ-03`, `REQ-14`).

Do not edit `_sync.py`, `driver.py`, or `__init__.py` in this task.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_async.py:29-55` — `AsyncDatabaseDriver` async context manager and lifecycle methods.
- `src/py/vertebra/db/driver/_common.py:246-258` — `_attach_checkout_lease_async` contract.
- `src/py/vertebra/db/adapters/databricks/core.py:1-80` — `DatabricksCore.create_async_rust_client` and `encode_parameters_json`.

## Contracts & Edge Cases

- `class AsyncDatabricksDriver(AsyncDatabaseDriver[DatabricksConfig])`:
  - `dialect_tag: ClassVar[int] = DATABRICKS_DIALECT_TAG`
  - `__slots__ = ("_client",)`
  - `__init__(self, config: DatabricksConfig, *, broker: Any = None, client: AsyncDatabricksClientProtocol | None = None) -> None`
  - `async def _ensure_client(self) -> AsyncDatabricksClientProtocol`: raises `InterfaceError` when closed; lazily instantiates `DatabricksCore.create_async_rust_client(self.config)` and calls `await self._attach_checkout_lease_async(client)` when `self._broker` is present.
  - `async def connect(self) -> Self`: calls `await self._ensure_client()`.
  - `async def close(self) -> None`: awaits `client.close()` (handling both awaitable and sync `close()` cleanly via `inspect.isawaitable`), clears `_client = None`, and sets `_closed = True` (idempotent).
  - `async def cursor(self, *, lazy_begin: bool = False) -> AsyncDatabricksCursorProtocol`: ensures client and returns native `AsyncDatabricksCursor`.
  - `async def execute(self, sql, parameters=None, **kwargs) -> int`
  - `async def execute_dml(self, sql, parameters=None, **kwargs) -> tuple[int, None]`
  - `async def execute_with_description(self, sql, parameters=None, **kwargs) -> tuple[list[tuple[Any, ...]], tuple[tuple[Any, ...], ...] | None]`
  - `async def fetch_rows(self, sql, parameters=None, **kwargs) -> list[tuple[Any, ...]]`
  - `async def fetch_dicts(self, sql, parameters=None, **kwargs) -> list[dict[str, Any]]`
  - `async def fetch_value(self, sql, parameters=None, **kwargs) -> Any`
  - `async def select_to_arrow(self, sql, parameters=None, **kwargs) -> ArrowCursor`
  - `async def cancel(self, statement_id: str | None = None) -> None`: idempotent no-op when `_client` is `None`.
- Use `@pytest.mark.anyio` (never `pytest-asyncio`) in tests.
- Zero inline `#` comments in Python code; use Google-style docstrings.

## Test Matrix

| Case | Expected Result |
| --- | --- |
| `async with driver:` lifecycle + idempotent `await close()` | Awaits native close once, clears `_client`, raises `InterfaceError` after close |
| `fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml`, `execute_with_description` | Encodes parameters to JSON and awaits single native client |
| `await cursor()` PEP 249 round-trip | Returns native `AsyncDatabricksCursor` and supports `async for row in cur` |
| `await select_to_arrow()` against loopback REST server | Returns `ArrowCursor` preserving rows and zero-row schema |
| Async checkout broker lease | Acquires lease without blocking event loop and releases on `await close()` |
| Task cancellation during slow poll | Cancels task cleanly without hanging the event loop |

## Verification

Run targeted pytest, ruff, and mypy on `_async.py` and its tests.

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_databricks_async_driver.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/databricks/_async.py src/py/tests/unit/db/test_databricks_async_driver.py
uv run --no-sync mypy src/py/vertebra/db/adapters/databricks/_async.py
```

## Acceptance Criteria

- `AsyncDatabricksDriver` mirrors `SyncDatabricksDriver` with non-blocking async broker lease checkout.
- All `@pytest.mark.anyio` unit tests, `ruff check`, and `mypy` pass.

[^driver-async]: `src/py/vertebra/db/driver/_async.py` — `AsyncDatabaseDriver` base contract.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::CommonDriverMixin` — Async checkout lease helper.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Lease and cursor rules.
