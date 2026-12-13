---
type: Task
id: "ch06:t10"
chapter_id: ch06-monolith-rewrites
title: "Extract testing/{_capture,_base}.py from testing/_client.py"
description: "Extract response capture primitives into testing/_capture.py and _BaseTestClient into testing/_base.py while preserving ch01 PyO3 Router and ch04 TestResponseSink integration."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t09"
read_set:
  - "src/py/vertebra/testing/_client.py:1-215"
  - "src/py/vertebra/testing/_client.py:1440-1656"
  - "src/py/vertebra/testing/_client.py:2385-2453"
files:
  - src/py/vertebra/testing/_capture.py
  - src/py/vertebra/testing/_base.py
tests:
  - src/py/tests/unit/testing/test_client.py
estimated_loc: 240
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: testing-client
    resource: "repo:src/py/vertebra/testing/_client.py::_BaseTestClient"
    title: "In-process test client base class and capture helpers"
tags:
  - refactoring
  - python
  - testing
  - modularity
---

# Task ch06:t10 — Extract testing/{_capture,_base}.py from testing/_client.py

## Objective & Scope Boundary

Extract `src/py/vertebra/testing/_capture.py` and `src/py/vertebra/testing/_base.py` from the post-`ch05` `src/py/vertebra/testing/_client.py`[^testing-client]. Do not delete `_client.py` or edit `testing/__init__.py` until `ch06:t11` creates `_sync.py` and `_async.py`. Preserve all upstream `ch01` PyO3 `Router`, parameterized mounts, Litestar path normalization, and `ch04` `TestResponseSink` changes.

## Bounded Read Manifest

- `src/py/vertebra/testing/_client.py:1-215` — imports, `__all__`, `_BaseTestClient.__slots__`, `__init__`, and properties.
- `src/py/vertebra/testing/_client.py:1440-1656` — response materialization, `before_send` hooks, body encoding, query and header normalization.
- `src/py/vertebra/testing/_client.py:2385-2453` — `_apply_route_content_type`, `_max_unread_frames`, `_CoroRunner`, `_CapturedDirectResult`, `_ResponseCapture`.

## Contracts & Edge Cases

- `src/py/vertebra/testing/_capture.py`:
  - Own `_apply_route_content_type`, `_max_unread_frames`, `_CoroRunner`, `_CapturedDirectResult`, and `_ResponseCapture` (plus any post-`ch04` `TestResponseSink` adapter helpers present in `_client.py`).
  - Declare sorted `__all__` tuple and explicit `__slots__` on `_ResponseCapture`.
- `src/py/vertebra/testing/_base.py`:
  - Own `_BaseTestClient` importing capture primitives from `vertebra.testing._capture`, response helpers from `vertebra.server.responses`, and `Vertebra` from `vertebra.framework.app`.
  - Keep class member order strict: `__slots__`, `__init__`, `@property` getters, public methods, private `_...` helpers.
- Zero inline `#` comments, top-level grouped imports, Google-style docstrings.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Static typing and lint | Run `ruff check`, `mypy`, and `pyright` on `testing/_capture.py` and `testing/_base.py` | Zero errors |
| Existing test client baseline | Run `src/py/tests/unit/testing/test_client.py` | Remains green before switchover |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/testing/_capture.py src/py/vertebra/testing/_base.py
uv run --no-sync mypy src/py/vertebra/testing/_capture.py src/py/vertebra/testing/_base.py
uv run --no-sync pyright src/py/vertebra/testing/_capture.py src/py/vertebra/testing/_base.py
uv run --no-sync pytest src/py/tests/unit/testing/test_client.py -q --tb=short
```

## Acceptance Criteria

- `testing/_capture.py` and `testing/_base.py` pass `ruff`, `mypy`, and `pyright` with zero inline `#` comments.
- All `ch01`–`ch05` routing, mount, and capture behavior is preserved intact.
