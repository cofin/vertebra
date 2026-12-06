---
type: Task
id: "ch01-databricks:t28"
chapter_id: ch01-databricks
title: "Implement AsyncDatabricksDriver and parametrize driver tests"
description: "Add AsyncDatabricksDriver inheriting _DatabricksDriverBase, awaiting AsyncDatabricksClient.close() directly without inspect.isawaitable, and parametrize test_driver.py across sync and async modes."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t27"
read_set:
  - "src/py/vertebra/db/driver/_async.py:29-55"
  - "src/py/vertebra/db/driver/_common.py:246-258"
  - "src/py/vertebra/db/adapters/bigquery/_async.py:50-179"
  - "src/py/vertebra/db/adapters/databricks/_base.py:1-80"
  - "src/py/vertebra/db/adapters/databricks/core.py:1-80"
files:
  - src/py/vertebra/db/adapters/databricks/_async.py
tests:
  - src/py/tests/unit/db/adapters/databricks/test_driver.py
estimated_loc: 280
plan_revision: 4
plan_commit: a75234db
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
  - id: cleanup-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "R1 no internal inspect.isawaitable probes, R3 shared base, R5 layout, R7 parametrized twin tests"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Checkout broker leases and native cursor contract"
tags:
  - databricks
  - driver
  - async
  - python
---

# Implement AsyncDatabricksDriver and parametrize driver tests

## Objective & Scope Boundary

Add `src/py/vertebra/db/adapters/databricks/_async.py` with `AsyncDatabricksDriver`, `AsyncDatabricksClientProtocol`, and `AsyncDatabricksCursorProtocol` (`REQ-03`, `REQ-14`) [^driver-async] [^adr-006], and extend `src/py/tests/unit/db/adapters/databricks/test_driver.py` to parametrize the shared sync and async contract tests over `mode` [^cleanup-spec].

`_base.py`, `_sync.py`, `driver.py`, and `__init__.py` are out of scope.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_async.py:29-55` — `AsyncDatabaseDriver` lifecycle [^driver-async].
- `src/py/vertebra/db/driver/_common.py:246-258` — `_attach_checkout_lease_async` [^driver-common].
- `src/py/vertebra/db/adapters/bigquery/_async.py:50-179` — Async protocols and driver header.
- `src/py/vertebra/db/adapters/databricks/_base.py:1-80` — `_DatabricksDriverBase` shared non-I/O members.
- `src/py/vertebra/db/adapters/databricks/core.py:1-80` — `create_async_rust_client`, `encode_parameters_json`.

## Contracts & Edge Cases

- `_async.py` follows R5 ordering (docstring, imports, `TYPE_CHECKING`, `__all__` sorted per `RUF022`, public, private; classes: slots, `__init__`, properties, public, private), avoids `PLC0415` and `BLE001`/`S110`/`S112`, satisfies Pyright unnecessary rules, and stays within workspace complexity limits [^cleanup-spec].
- `class AsyncDatabricksDriver(_DatabricksDriverBase, AsyncDatabaseDriver[DatabricksConfig])` with `__slots__ = ("_client",)` inheriting `_DatabricksDriverBase` first (R3) [^cleanup-spec].
- `__init__(self, config: DatabricksConfig, *, broker: SyncBrokerLeaseSource | AsyncBrokerLeaseSource | None = None, client: AsyncDatabricksClientProtocol | None = None)` types `broker` without `Any` (imported under `TYPE_CHECKING` from `vertebra.db.driver._common`).
- `async _ensure_client()` raises `InterfaceError` after close, creates the client lazily, and awaits `_attach_checkout_lease_async(client)` when a broker is present [^driver-common] [^adr-006].
- **Direct await (R1):** `async close()` awaits `await client.close()` directly with NO `inspect.isawaitable` probe on our own `AsyncDatabricksClient.close()`, clears `_client`, and is idempotent [^cleanup-spec].
- `async cursor(*, lazy_begin=False)` returns the native `AsyncDatabricksCursor`.
- `execute`, `execute_dml`, `execute_with_description`, `fetch_rows`, `fetch_dicts`, `fetch_value`, `select_to_arrow`, and `cancel` mirror `t27` with `await`, reusing `_DatabricksDriverBase` non-I/O helpers.
- Tests use `@pytest.mark.anyio`, never `pytest-asyncio`.
- Google-style docstrings and no inline `#` comments.

## Test Matrix

In `src/py/tests/unit/db/adapters/databricks/test_driver.py` parametrized over `mode` (`"sync"`, `"async"`) via `tests.unit.db._doubles.settle` (plus async-only cancellation):

| Case | Expected Result |
| --- | --- |
| MRO check (`mode` parametrized) | `_DatabricksDriverBase` precedes the mode base class |
| Context manager and double `close()` (`mode` parametrized) | Client closed once; query after close raises `InterfaceError` |
| Each query method (`mode` parametrized) | Forwards encoded `parameters_json` to the mode fake |
| `cursor()` (`mode` parametrized) | Iterates fake rows and forwards `param_encoder` |
| Broker present (`mode` parametrized) | Lease attached through the mode checkout helper |
| Task cancelled during a slow async fake `fetch_rows` | `CancelledError` propagates; the event loop does not hang |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/adapters/databricks/test_driver.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/databricks/_async.py src/py/tests/unit/db/adapters/databricks/test_driver.py
uv run --no-sync mypy src/py/vertebra/db/adapters/databricks/_async.py
```

## Acceptance Criteria

- `AsyncDatabricksDriver` inherits `_DatabricksDriverBase` first, awaits `client.close()` directly without `inspect.isawaitable`, and types `broker` without `Any`.
- `test_driver.py` runs shared sync/async scenarios through `mode` parametrization plus async cancellation.
- `pytest`, `ruff check`, and `mypy` exit `0`.

[^driver-async]: `src/py/vertebra/db/driver/_async.py` — `AsyncDatabaseDriver` base contract.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::CommonDriverMixin` — Async checkout lease helper.
[^cleanup-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — R1, R3, R5, and R7 rules.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Lease and cursor rules.
