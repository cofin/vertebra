---
type: Task
id: "ch01-databricks:t15"
chapter_id: ch01-databricks
title: "Implement SyncDatabricksDriver and unit tests"
description: "Add SyncDatabricksDriver subclassing SyncDatabaseDriver with shared single-call methods, native cursors, ArrowCursor handoff, and checkout broker leases."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t14"
read_set:
  - "src/py/vertebra/db/driver/_sync.py:22-100"
  - "src/py/vertebra/db/adapters/bigquery/_sync.py:49-110"
  - "src/py/vertebra/db/adapters/databricks/core.py:1-80"
files:
  - src/py/vertebra/db/adapters/databricks/_sync.py
tests:
  - src/py/tests/unit/db/test_databricks_sync_driver.py
estimated_loc: 210
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: driver-sync
    resource: src/py/vertebra/db/driver/_sync.py
    title: "SyncDatabaseDriver base contract"
  - id: bigquery-sync
    resource: src/py/vertebra/db/adapters/bigquery/_sync.py
    title: "Reference synchronous cloud analytical driver"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Checkout broker leases and native cursor contract"
tags:
  - databricks
  - driver
  - sync
  - python
---

# Implement SyncDatabricksDriver and unit tests

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/databricks/_sync.py` implementing `SyncDatabricksDriver`, `SyncDatabricksClientProtocol`, and `SyncDatabricksCursorProtocol`, paired with unit tests in `src/py/tests/unit/db/test_databricks_sync_driver.py` (`REQ-03`, `REQ-14`).

Do not edit `_async.py`, `driver.py`, or `__init__.py` in this task.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_sync.py:22-100` — `SyncDatabaseDriver` lifecycle and query signatures.
- `src/py/vertebra/db/adapters/bigquery/_sync.py:49-110` — Structural protocols for sync client and cursor test doubles.
- `src/py/vertebra/db/adapters/databricks/core.py:1-80` — `DatabricksCore.create_sync_rust_client` and `encode_parameters_json`.

## Contracts & Edge Cases

- `class SyncDatabricksDriver(SyncDatabaseDriver[DatabricksConfig])`:
  - `dialect_tag: ClassVar[int] = DATABRICKS_DIALECT_TAG`
  - `__slots__ = ("_client",)`
  - `__init__(self, config: DatabricksConfig, *, broker: Any = None, client: SyncDatabricksClientProtocol | None = None) -> None`
  - `_ensure_client(self) -> SyncDatabricksClientProtocol`: raises `InterfaceError` if `self._closed` is `True`; creates client lazily via `DatabricksCore.create_sync_rust_client(self.config)` and attaches a checkout broker lease via `self._attach_checkout_lease(client)` when `self._broker` is present.
  - `connect(self) -> Self`: clears `_closed` if never closed (or recreates client on reconnect) and calls `_ensure_client()`.
  - `close(self) -> None`: calls `client.close()` if `_client` is set, clears `_client = None`, and sets `_closed = True` (idempotent).
  - `cursor(self, *, lazy_begin: bool = False) -> SyncDatabricksCursorProtocol`: delegates to `self._ensure_client().cursor(param_encoder=..., lazy_begin=lazy_begin)`.
  - `execute(self, sql, parameters=None, **kwargs) -> int`: delegates to `execute_dml` or `query` and returns affected row count (`>= 0`).
  - `execute_dml(self, sql, parameters=None, **kwargs) -> tuple[int, None]`: delegates directly to native `client.execute_dml`.
  - `execute_with_description(self, sql, parameters=None, **kwargs) -> tuple[list[tuple[Any, ...]], tuple[tuple[Any, ...], ...] | None]`: calls `client.query` and constructs 7-tuples + row tuples from the reply.
  - `fetch_rows(self, sql, parameters=None, **kwargs) -> list[tuple[Any, ...]]`: calls native `client.fetch_rows`.
  - `fetch_dicts(self, sql, parameters=None, **kwargs) -> list[dict[str, Any]]`: calls native `client.fetch_dicts`.
  - `fetch_value(self, sql, parameters=None, **kwargs) -> Any`: calls native `client.fetch_value`.
  - `select_to_arrow(self, sql, parameters=None, **kwargs) -> ArrowCursor`: calls native `client.query_arrow` and wraps or returns `ArrowCursor` backed by `ShmCapsule`.
  - `cancel(self, statement_id: str | None = None) -> None`: idempotent no-op when `_client` is `None`; otherwise calls `_client.cancel(statement_id)`.
- Zero inline `#` comments in Python code; use Google-style docstrings.

## Test Matrix

| Case | Expected Result |
| --- | --- |
| Context manager enter/exit + idempotent `close()` | Closes native client once, clears `_client`, raises `InterfaceError` on query after close |
| `fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml`, `execute_with_description` | Encodes parameters to JSON and forwards to single native client |
| `cursor()` PEP 249 round-trip | Returns native `SyncDatabricksCursor` and forwards `param_encoder` |
| `select_to_arrow()` against local REST loopback server | Returns `ArrowCursor` with expected rows and zero-row schema |
| Checkout broker lease | Acquires one lease on client creation and releases it on `close()` |
| Missing `vertebra._databricks` module | Raises `MissingDependencyError` naming `vertebra-core[databricks]` |

## Verification

Run targeted pytest, ruff, and mypy on `_sync.py` and its tests.

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_databricks_sync_driver.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/databricks/_sync.py src/py/tests/unit/db/test_databricks_sync_driver.py
uv run --no-sync mypy src/py/vertebra/db/adapters/databricks/_sync.py
```

## Acceptance Criteria

- `SyncDatabricksDriver` implements the full `SyncDatabaseDriver` contract over `vertebra._databricks`.
- `close()` releases any attached broker lease and clears `_client`.
- All unit tests, `ruff check`, and `mypy` pass.

[^driver-sync]: `src/py/vertebra/db/driver/_sync.py` — `SyncDatabaseDriver` base contract.
[^bigquery-sync]: `src/py/vertebra/db/adapters/bigquery/_sync.py` — Reference sync driver layout.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Lease and cursor rules.
