---
type: Task
id: "ch06:t29"
chapter_id: ch06-monolith-rewrites
title: "Extract extensions/sqlspec/proxy/async_driver.py from proxy/sync.py"
description: "Move ProxyAsyncDriver and ProxyAsyncSessionContext into extensions/sqlspec/proxy/async_driver.py and wire extensions/sqlspec/proxy/__init__.py."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t28"
read_set:
  - "src/py/vertebra/extensions/sqlspec/proxy/sync.py::ProxyAsyncDriver"
  - "src/py/vertebra/extensions/sqlspec/proxy/__init__.py:1-30"
files:
  - src/py/vertebra/extensions/sqlspec/proxy/sync.py
  - src/py/vertebra/extensions/sqlspec/proxy/async_driver.py
  - src/py/vertebra/extensions/sqlspec/proxy/__init__.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_proxy.py
estimated_loc: 180
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: sqlspec-proxy
    resource: "repo:src/py/vertebra/extensions/sqlspec/proxy.py::ProxyAsyncDriver"
    title: "Async SQLSpec broker proxy driver"
tags:
  - refactoring
  - python
  - sqlspec
  - modularity
---

# Task ch06:t29 — Extract extensions/sqlspec/proxy/async_driver.py from proxy/sync.py

## Objective & Scope Boundary

Extract `ProxyAsyncDriver` and `ProxyAsyncSessionContext` out of `src/py/vertebra/extensions/sqlspec/proxy/sync.py` into `src/py/vertebra/extensions/sqlspec/proxy/async_driver.py` and update `proxy/__init__.py`[^sqlspec-proxy].

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/proxy/sync.py::ProxyAsyncDriver` — `ProxyAsyncDriver` and `ProxyAsyncSessionContext`.
- `src/py/vertebra/extensions/sqlspec/proxy/__init__.py:1-30` — package exports.

## Contracts & Edge Cases

- `src/py/vertebra/extensions/sqlspec/proxy/async_driver.py`:
  - Own `ProxyAsyncDriver` and `ProxyAsyncSessionContext` with `__all__ = ("ProxyAsyncDriver", "ProxyAsyncSessionContext")`.
- `src/py/vertebra/extensions/sqlspec/proxy/sync.py`:
  - Retain only `ProxySyncDriver` and `ProxySyncSessionContext` with `__all__ = ("ProxySyncDriver", "ProxySyncSessionContext")`.
- `src/py/vertebra/extensions/sqlspec/proxy/__init__.py`:
  - Re-export all four public classes from `sync.py` and `async_driver.py`.
- Zero inline `#` comments across all three files.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Proxy unit suite | Run `src/py/tests/unit/extensions/sqlspec/test_proxy.py` | All tests pass |
| Static checks | Run `ruff check`, `mypy`, and `pyright` on `extensions/sqlspec/proxy/` | Zero errors |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/proxy/
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/proxy/
uv run --no-sync pyright src/py/vertebra/extensions/sqlspec/proxy/
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_proxy.py -q --tb=short
```

## Acceptance Criteria

- `extensions/sqlspec/proxy/` contains `__init__.py`, `base.py`, `streaming.py`, `sync.py`, and `async_driver.py`.
- All four public exports stay identical and all static checks plus `test_proxy.py` pass.
