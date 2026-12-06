---
type: Task
id: "ch01-databricks:t27"
chapter_id: ch01-databricks
title: "Implement SyncDatabricksDriver"
description: "Add SyncDatabricksDriver delegating every query method to the native single-call methods, with native cursors, ArrowCursor handoff, and checkout broker leases."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t26"
read_set:
  - "src/py/vertebra/db/driver/_sync.py:22-100"
  - "src/py/vertebra/db/driver/_common.py:266-280"
  - "src/py/vertebra/db/adapters/bigquery/_sync.py:49-178"
  - "src/py/vertebra/db/adapters/databricks/core.py:1-80"
files:
  - src/py/vertebra/db/adapters/databricks/_sync.py
tests:
  - src/py/tests/unit/db/test_databricks_sync_driver.py
estimated_loc: 300
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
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
    title: "Reference sync client and cursor protocols"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Checkout broker leases and native cursor contract"
tags:
  - databricks
  - driver
  - python
---

# Implement SyncDatabricksDriver

## Objective & Scope Boundary

Add `src/py/vertebra/db/adapters/databricks/_sync.py` with `SyncDatabricksDriver`, `SyncDatabricksClientProtocol`, and `SyncDatabricksCursorProtocol` (`REQ-03`, `REQ-14`). Each method is a thin delegation to the native client (about 15 lines each).

`_async.py`, `driver.py`, and `__init__.py` are out of scope.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_sync.py:22-100` — `SyncDatabaseDriver` lifecycle and signatures.
- `src/py/vertebra/db/driver/_common.py:266-280` — `_attach_checkout_lease`.
- `src/py/vertebra/db/adapters/bigquery/_sync.py:49-178` — Client and cursor protocols and driver header.
- `src/py/vertebra/db/adapters/databricks/core.py:1-80` — `create_sync_rust_client`, `encode_parameters_json`.

## Contracts & Edge Cases

- `class SyncDatabricksDriver(SyncDatabaseDriver[DatabricksConfig])` with `dialect_tag = DATABRICKS_DIALECT_TAG` and `__slots__ = ("_client",)`.
- `__init__(self, config, *, broker=None, client: SyncDatabricksClientProtocol | None = None)`.
- `_ensure_client()` raises `InterfaceError` after `close()`, creates the client lazily, and calls `self._attach_checkout_lease(client)` when a broker is present.
- `connect()`, `close()` (idempotent; closes the client once and clears `_client`), `cursor(*, lazy_begin=False)` (passes `param_encoder`).
- `execute` returns the affected row count; `execute_dml` returns `client.execute_dml(...)`.
- `execute_with_description` builds rows and 7-tuples from `client.query(...)`.
- `fetch_rows`, `fetch_dicts`, `fetch_value` call the matching native methods with `parameters_json=DatabricksCore.encode_parameters_json(parameters)`.
- `select_to_arrow` returns `client.query_arrow(...)`.
- `cancel(statement_id=None)` is a no-op without a client.
- Google-style docstrings and no inline `#` comments.

## Test Matrix

Tests use a fake client satisfying `SyncDatabricksClientProtocol`.

| Case | Expected Result |
| --- | --- |
| Context manager and double `close()` | Client closed once; query after close raises `InterfaceError` |
| Each query method | Forwards encoded `parameters_json` to the fake |
| `cursor()` | Returns the fake cursor and forwards `param_encoder` |
| Broker present | One lease attached on client creation |
| Native module missing | `MissingDependencyError` naming `vertebra-core[databricks]` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_databricks_sync_driver.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/databricks/_sync.py src/py/tests/unit/db/test_databricks_sync_driver.py
uv run --no-sync mypy src/py/vertebra/db/adapters/databricks/_sync.py
```

## Acceptance Criteria

- `SyncDatabricksDriver` covers the `SyncDatabaseDriver` contract over `vertebra._databricks`.
- `pytest`, `ruff check`, and `mypy` exit `0`.

[^driver-sync]: `src/py/vertebra/db/driver/_sync.py` — `SyncDatabaseDriver` base contract.
[^bigquery-sync]: `src/py/vertebra/db/adapters/bigquery/_sync.py` — Reference sync driver layout.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Lease and cursor rules.
