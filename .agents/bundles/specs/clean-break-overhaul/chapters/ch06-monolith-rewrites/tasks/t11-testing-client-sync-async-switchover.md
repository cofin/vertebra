---
type: Task
id: "ch06:t11"
chapter_id: ch06-monolith-rewrites
title: "Extract testing/{_sync,_async}.py, update testing/__init__.py, and delete testing/_client.py"
description: "Move SyncTestClient and create_test_client into testing/_sync.py, AsyncTestClient and create_async_test_client into testing/_async.py, update testing/__init__.py, and delete testing/_client.py."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t10"
  - "ch06:t12"
read_set:
  - "src/py/vertebra/testing/_client.py:1657-2384"
  - "src/py/vertebra/testing/__init__.py:1-47"
files:
  - src/py/vertebra/testing/_sync.py
  - src/py/vertebra/testing/_async.py
  - src/py/vertebra/testing/__init__.py
  - src/py/vertebra/testing/_client.py
tests:
  - src/py/tests/unit/testing/test_client.py
  - src/py/tests/unit/testing/test_client_websocket_routes.py
  - src/py/tests/unit/testing/test_background_response_and_direct_submit.py
estimated_loc: 210
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: testing-client
    resource: "repo:src/py/vertebra/testing/_client.py::SyncTestClient"
    title: "Sync and async test clients slated for split"
tags:
  - refactoring
  - python
  - testing
  - clean-break
---

# Task ch06:t11 — Extract testing/{_sync,_async}.py, update testing/__init__.py, and delete testing/_client.py

## Objective & Scope Boundary

Create `src/py/vertebra/testing/_sync.py` and `src/py/vertebra/testing/_async.py`, switch `src/py/vertebra/testing/__init__.py` to import from them, and delete `src/py/vertebra/testing/_client.py` with zero compatibility shim (`PY-07`)[^testing-client].

## Bounded Read Manifest

- `src/py/vertebra/testing/_client.py:1657-2046` and `:2338-2360` — `SyncTestClient` and `create_test_client`.
- `src/py/vertebra/testing/_client.py:2048-2336` and `:2362-2384` — `AsyncTestClient` and `create_async_test_client`.
- `src/py/vertebra/testing/__init__.py:1-47` — public `vertebra.testing` exports.

## Contracts & Edge Cases

- `src/py/vertebra/testing/_sync.py`:
  - Define `SyncTestClient(_BaseTestClient)` and `create_test_client`, `__all__ = ("SyncTestClient", "create_test_client")`.
- `src/py/vertebra/testing/_async.py`:
  - Define `AsyncTestClient(_BaseTestClient)` and `create_async_test_client`, `__all__ = ("AsyncTestClient", "create_async_test_client")`.
- `src/py/vertebra/testing/__init__.py`:
  - Replace the `from vertebra.testing._client import ...` block with imports from `vertebra.testing._async` and `vertebra.testing._sync`. Keep `__all__` identical.
- Delete `src/py/vertebra/testing/_client.py` and verify `rg -l --no-ignore-vcs "testing\._client|from vertebra\.testing import.*\b_client\b" src/py/ src/rs/vertebra-* tools/` is empty.
- Zero inline `#` comments, explicit `__slots__`, Google-style docstrings.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Zero stale references | Run `rg -l --no-ignore-vcs "testing\._client\|from vertebra\.testing import.*\b_client\b" src/py/ src/rs/vertebra-* tools/` | Zero matches |
| Full `unit/testing/` suite | Run `test_client.py`, `test_client_websocket_routes.py`, `test_background_response_and_direct_submit.py` | All sync, async, WebSocket, and direct-submit tests pass |
| Static checks | Run `ruff check`, `mypy`, and `pyright` on `src/py/vertebra/testing/` | Zero errors |

## Verification

```bash
test -z "$(rg -l --no-ignore-vcs "testing\._client|from vertebra\.testing import.*\b_client\b" src/py/ src/rs/vertebra-* tools/)"
uv run --no-sync ruff check src/py/vertebra/testing/
uv run --no-sync mypy src/py/vertebra/testing/
uv run --no-sync pyright src/py/vertebra/testing/
uv run --no-sync pytest src/py/tests/unit/testing/test_client.py src/py/tests/unit/testing/test_client_websocket_routes.py src/py/tests/unit/testing/test_background_response_and_direct_submit.py -q --tb=short
```

## Acceptance Criteria

- `src/py/vertebra/testing/_client.py` is deleted and replaced by `_base.py`, `_sync.py`, `_async.py`, and `_capture.py`.
- `vertebra.testing` public exports (`SyncTestClient`, `AsyncTestClient`, `create_test_client`, `create_async_test_client`) are unchanged.
- All static checks and testing suites pass.

Retarget the telemetry test import of `_CapturedDirectResult` to `testing._capture`.
