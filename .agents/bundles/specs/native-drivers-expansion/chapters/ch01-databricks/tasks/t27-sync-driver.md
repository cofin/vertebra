---
type: Task
id: "ch01-databricks:t27"
chapter_id: ch01-databricks
title: "Implement _DatabricksDriverBase and SyncDatabricksDriver"
description: "Add _DatabricksDriverBase for shared non-I/O members and SyncDatabricksDriver delegating to the native client with typed broker, native cursors, ArrowCursor handoff, and sync driver tests."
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
  - src/py/vertebra/db/adapters/databricks/_base.py
  - src/py/vertebra/db/adapters/databricks/_sync.py
tests:
  - src/py/tests/unit/db/adapters/databricks/test_driver.py
estimated_loc: 300
plan_revision: 4
plan_commit: a75234db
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
  - id: cleanup-base
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "R3 shared _base.py mixin contract for database adapter twins"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Checkout broker leases and native cursor contract"
tags:
  - databricks
  - driver
  - python
---

# Implement _DatabricksDriverBase and SyncDatabricksDriver

## Objective & Scope Boundary

Add `src/py/vertebra/db/adapters/databricks/_base.py` defining `_DatabricksDriverBase` for shared non-I/O members [^cleanup-base], and `src/py/vertebra/db/adapters/databricks/_sync.py` with `SyncDatabricksDriver`, `SyncDatabricksClientProtocol`, and `SyncDatabricksCursorProtocol` (`REQ-03`, `REQ-14`) [^driver-sync] [^adr-006]. Create `src/py/tests/unit/db/adapters/databricks/test_driver.py` structured for `mode`-parametrized driver tests (extended to async in `t28`).

`_async.py`, `driver.py`, and `__init__.py` are out of scope.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_sync.py:22-100` — `SyncDatabaseDriver` lifecycle and signatures [^driver-sync].
- `src/py/vertebra/db/driver/_common.py:266-280` — `_attach_checkout_lease` and typed broker seam.
- `src/py/vertebra/db/adapters/bigquery/_sync.py:49-178` — Client and cursor protocols and driver header [^bigquery-sync].
- `src/py/vertebra/db/adapters/databricks/core.py:1-80` — `create_sync_rust_client`, `encode_parameters_json`.

## Contracts & Edge Cases

- Both `_base.py` and `_sync.py` follow R5 ordering (docstring, imports, `TYPE_CHECKING`, `__all__` sorted per `RUF022`, public, private; classes: slots, `__init__`, properties, public, private), avoid `PLC0415` and `BLE001`/`S110`/`S112`, satisfy Pyright unnecessary rules, and stay within workspace complexity limits [^cleanup-base].
- **`_base.py` (R3):** `class _DatabricksDriverBase(CommonDriverMixin[DatabricksConfig])` with `__slots__ = ()`, `dialect = "databricks"`, `dialect_tag = DATABRICKS_DIALECT_TAG`, shared `__init__(self, config: DatabricksConfig, *, broker: SyncBrokerLeaseSource | AsyncBrokerLeaseSource | None = None)` (typed under `TYPE_CHECKING` from `vertebra.db.driver._common`, never `Any`), `closed`, and shared pure non-I/O helpers (such as building 7-tuple column descriptions from native query metadata and encoding parameters).
- **`_sync.py`:** `class SyncDatabricksDriver(_DatabricksDriverBase, SyncDatabaseDriver[DatabricksConfig])` with `__slots__ = ("_client",)` inheriting `_DatabricksDriverBase` first so MRO resolves shared members without an extra call frame [^cleanup-base].
- `__init__(self, config: DatabricksConfig, *, broker: SyncBrokerLeaseSource | AsyncBrokerLeaseSource | None = None, client: SyncDatabricksClientProtocol | None = None)`.
- `_ensure_client()` raises `InterfaceError` after `close()`, creates the client lazily, and calls `self._attach_checkout_lease(client)` when a broker is present [^adr-006].
- `connect()`, `close()` (idempotent; closes the client once and clears `_client`), `cursor(*, lazy_begin=False)` (passes `param_encoder`).
- `execute` returns the affected row count; `execute_dml` returns `client.execute_dml(...)`.
- `execute_with_description` builds rows and 7-tuples via the shared `_DatabricksDriverBase` helper from `client.query(...)`.
- `fetch_rows`, `fetch_dicts`, `fetch_value` call the matching native methods with `parameters_json=DatabricksCore.encode_parameters_json(parameters)`.
- `select_to_arrow` returns `client.query_arrow(...)`.
- `cancel(statement_id=None)` is a no-op without a client.
- Google-style docstrings and no inline `#` comments.

## Test Matrix

In `src/py/tests/unit/db/adapters/databricks/test_driver.py` using a fake client satisfying `SyncDatabricksClientProtocol` and `mode`-ready helpers (`tests.unit.db._doubles.settle` for `t28`):

| Case | Expected Result |
| --- | --- |
| MRO check | `_DatabricksDriverBase` precedes `SyncDatabaseDriver` in `SyncDatabricksDriver.__mro__` |
| Context manager and double `close()` | Client closed once; query after close raises `InterfaceError` |
| Each query method | Forwards encoded `parameters_json` to the fake |
| `cursor()` | Returns the fake cursor and forwards `param_encoder` |
| Broker present | One lease attached on client creation |
| Native module missing | `MissingDependencyError` naming `vertebra-core[databricks]` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/adapters/databricks/test_driver.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/databricks/_base.py src/py/vertebra/db/adapters/databricks/_sync.py src/py/tests/unit/db/adapters/databricks/test_driver.py
uv run --no-sync mypy src/py/vertebra/db/adapters/databricks/_base.py src/py/vertebra/db/adapters/databricks/_sync.py
```

## Acceptance Criteria

- `_DatabricksDriverBase` owns all non-I/O members shared by sync and async drivers with `__slots__ = ()`.
- `SyncDatabricksDriver` inherits `_DatabricksDriverBase` first, types `broker` without `Any`, and covers the `SyncDatabaseDriver` contract over `vertebra._databricks`.
- `pytest`, `ruff check`, and `mypy` exit `0`.

[^driver-sync]: `src/py/vertebra/db/driver/_sync.py` — `SyncDatabaseDriver` base contract.
[^bigquery-sync]: `src/py/vertebra/db/adapters/bigquery/_sync.py` — Reference sync driver layout.
[^cleanup-base]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — R3 shared `_base.py` mixin contract.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Lease and cursor rules.
