---
type: Task
id: "ch06:t28"
chapter_id: ch06-monolith-rewrites
title: "Convert extensions/sqlspec/proxy.py into proxy/{__init__,base,streaming,sync}.py"
description: "Convert extensions/sqlspec/proxy.py into a same-name package separating base mixin, chunk row sources, and sync proxy driver while preserving ch03 cached-statement and vectorcall optimizations."
worksheet_format: compact
status: stable
state: completed
priority: medium
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlspec/proxy.py:80-165"
  - "src/py/vertebra/extensions/sqlspec/proxy.py:1450-1765"
files:
  - src/py/vertebra/extensions/sqlspec/proxy.py
  - src/py/vertebra/extensions/sqlspec/proxy/__init__.py
  - src/py/vertebra/extensions/sqlspec/proxy/base.py
  - src/py/vertebra/extensions/sqlspec/proxy/streaming.py
  - src/py/vertebra/extensions/sqlspec/proxy/sync.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_proxy.py
estimated_loc: 230
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6886701d
sources:
  - id: sqlspec-proxy
    resource: "repo:src/py/vertebra/extensions/sqlspec/proxy.py::ProxySyncDriver"
    title: "SQLSpec broker proxy driver monolith"
tags:
  - refactoring
  - python
  - sqlspec
  - modularity
---

# Task ch06:t28 — Convert extensions/sqlspec/proxy.py into proxy/{__init__,base,streaming,sync}.py

## Objective & Scope Boundary

Convert `src/py/vertebra/extensions/sqlspec/proxy.py` into a same-name package `src/py/vertebra/extensions/sqlspec/proxy/` so `sqlspec/__init__.py`, `sqlspec/plugin.py`, and all 4 test suites keep importing `vertebra.extensions.sqlspec.proxy` unchanged[^sqlspec-proxy]. Extract `_BaseProxyDriverMixin` + error/value helpers into `base.py`, chunk row sources into `streaming.py`, `ProxySyncDriver` + `ProxySyncSessionContext` (and temporarily async classes until `ch06:t29`) into `sync.py`, and delete `proxy.py`. Preserve all `ch03` cached-statement, vectorcall, and positional-row changes.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/proxy.py:80-165` — `__all__`, `_BaseProxyDriverMixin`, and `ProxySyncDriver` header.
- `src/py/vertebra/extensions/sqlspec/proxy.py:1450-1765` — `ProxySyncSessionContext`, `ProxyAsyncSessionContext`, `_raise_for_error`, `_unwrap_typed_value`, `_BrokerChunkSyncRowSource`, `_BrokerChunkAsyncRowSource`.

## Contracts & Edge Cases

- `src/py/vertebra/extensions/sqlspec/proxy/base.py`:
  - Own `_BaseProxyDriverMixin`, `_raise_for_error`, and `_unwrap_typed_value`.
- `src/py/vertebra/extensions/sqlspec/proxy/streaming.py`:
  - Own `_BrokerChunkSyncRowSource` and `_BrokerChunkAsyncRowSource`.
- `src/py/vertebra/extensions/sqlspec/proxy/sync.py`:
  - Own `ProxySyncDriver` and `ProxySyncSessionContext` (and temporarily `ProxyAsyncDriver`/`ProxyAsyncSessionContext` until `ch06:t29`).
- `src/py/vertebra/extensions/sqlspec/proxy/__init__.py`:
  - Export `__all__ = ("ProxyAsyncDriver", "ProxyAsyncSessionContext", "ProxySyncDriver", "ProxySyncSessionContext")`.
- Delete `src/py/vertebra/extensions/sqlspec/proxy.py`. Zero inline `#` comments.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| SQLSpec proxy suite | Run `src/py/tests/unit/extensions/sqlspec/test_proxy.py` | All sync/async proxy, Arrow SHM, streaming, and stack tests pass |
| Static checks | Run `ruff check`, `mypy`, and `pyright` on `extensions/sqlspec/proxy/` | Zero errors |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/proxy/
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/proxy/
uv run --no-sync pyright src/py/vertebra/extensions/sqlspec/proxy/
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_proxy.py -q --tb=short
```

## Acceptance Criteria

- `extensions/sqlspec/proxy.py` is deleted and replaced by `extensions/sqlspec/proxy/{__init__,base,streaming,sync}.py`.
- All `ch03` cached-statement and vectorcall optimizations remain intact.
- All static checks and `test_proxy.py` pass.

Retarget the private _raise_for_error import to proxy.base. Projection and validation helpers stay with the base.
