---
type: Task
id: "ch05:t32"
chapter_id: ch05-dead-code-and-dedup
title: "Delete dead Python helpers _build_mount_adapters, ExceptionDispatchContext.with_overrides, and Worker.cgroup_quota"
description: "Delete uncalled _build_mount_adapters alias, ExceptionDispatchContext.with_overrides, and Worker.cgroup_quota (including unused startup CgroupQuota.detect() in worker.py) after confirming zero src/rs lookups."
worksheet_format: compact
status: stable
state: in_progress
priority: P1
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/server/_mounts.py:40-55"
  - "src/py/vertebra/server/_mounts.py:600-622"
  - "src/py/vertebra/server/_exception_policy.py:85-145"
  - "src/py/vertebra/server/worker.py:110-165"
  - "src/py/vertebra/server/worker.py:250-296"
  - "src/py/vertebra/server/worker.py:338-355"
  - "src/py/tests/unit/server/test_e2e.py:15-30"
  - "src/py/tests/unit/server/test_e2e.py:165-195"
  - "src/py/tests/unit/server/test_exception_policy.py:405-430"
files:
  - src/py/vertebra/server/_mounts.py
  - src/py/vertebra/server/_exception_policy.py
  - src/py/vertebra/server/worker.py
tests:
  - src/py/tests/unit/server/test_e2e.py
  - src/py/tests/unit/server/test_exception_policy.py
  - src/py/tests/unit/server/test_runtime_tuning.py
estimated_loc: 75
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch05
claimed_at: 2026-12-13T05:21:00Z
commit: null
sources:
  - id: server-mounts
    resource: "repo:src/py/vertebra/server/_mounts.py::_build_mount_adapters"
    title: "Dead _build_mount_adapters alias"
  - id: server-exc-policy
    resource: "repo:src/py/vertebra/server/_exception_policy.py::ExceptionDispatchContext"
    title: "Dead ExceptionDispatchContext.with_overrides method"
  - id: server-worker
    resource: "repo:src/py/vertebra/server/worker.py::Worker"
    title: "Dead Worker.cgroup_quota property and startup detect call"
tags:
  - server
  - dead-code
  - cleanup
---

# ch05:t32 — Delete Dead Python Helpers `_build_mount_adapters`, `ExceptionDispatchContext.with_overrides`, and `Worker.cgroup_quota`

## Objective & Scope Boundary

Delete three dead Python server helpers (`_build_mount_adapters`, `ExceptionDispatchContext.with_overrides`, and `Worker.cgroup_quota` along with its unused `_cgroup_quota` `__slots__` entry and startup `CgroupQuota.detect()` call), migrating unit tests onto `_instantiate_mount_runners` and direct `ExceptionDispatchContext(...)` construction[^server-mounts][^server-exc-policy][^server-worker].

Keep `CgroupQuota` itself in `vertebra.server._runtime_tuning` intact (`test_runtime_tuning.py` and server launch tuning still use `CgroupQuota`). Zero `src/rs` string lookups reference any of these three symbols.

## Bounded Read Manifest

- `src/py/vertebra/server/_mounts.py:40-55` and `600-622` — `__all__` and one-line alias `_build_mount_adapters`.
- `src/py/vertebra/server/_exception_policy.py:85-145` — `ExceptionDispatchContext.with_overrides`.
- `src/py/vertebra/server/worker.py:110-165`, `250-296`, and `338-355` — `CgroupQuota` import, `_cgroup_quota` `__slots__` attribute, `cgroup_quota` property, and `_setup_runtime` detect call.
- `src/py/tests/unit/server/test_e2e.py:15-30` and `165-195` — Mount protocol auto-detection tests calling `_build_mount_adapters`.
- `src/py/tests/unit/server/test_exception_policy.py:405-430` — Test calling `ctx.with_overrides(...)`.

## Contracts & Edge Cases

- **`server/_mounts.py`**: delete `_build_mount_adapters` and remove `"_build_mount_adapters"` from `__all__`; keep `_instantiate_mount_runners` intact.
- **`server/_exception_policy.py`**: delete `ExceptionDispatchContext.with_overrides`.
- **`server/worker.py`**: remove `CgroupQuota` import, `"_cgroup_quota"` from `__slots__`, `self._cgroup_quota = None` in `__init__`, `cgroup_quota` property, and `self._cgroup_quota = CgroupQuota.detect()` in `_setup_runtime`.
- **Tests**:
  - Update `test_e2e.py` lines 19 and 169-190 to import and test `_instantiate_mount_runners` directly.
  - Update `src/py/tests/unit/server/test_exception_policy.py:405-430` to construct `ExceptionDispatchContext(error_handler=_worker_error_handler)` directly without calling `with_overrides`.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Mount runner auto-detection | `src/py/tests/unit/server/test_e2e.py` | `_instantiate_mount_runners` detects WSGI, ASGI, and explicit protocol mounts identically. |
| Exception dispatch policy | `src/py/tests/unit/server/test_exception_policy.py` | `ExceptionDispatchContext` hook flags and error-handler precedence pass without `with_overrides`. |
| Runtime tuning cgroup detection | `src/py/tests/unit/server/test_runtime_tuning.py` | Standalone `CgroupQuota` tests remain green. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/server/_mounts.py src/py/vertebra/server/_exception_policy.py src/py/vertebra/server/worker.py src/py/tests/unit/server/test_e2e.py src/py/tests/unit/server/test_exception_policy.py
uv run --no-sync mypy src/py/vertebra/server/_mounts.py src/py/vertebra/server/_exception_policy.py src/py/vertebra/server/worker.py
uv run --no-sync pytest src/py/tests/unit/server/test_e2e.py src/py/tests/unit/server/test_exception_policy.py src/py/tests/unit/server/test_runtime_tuning.py -q --tb=short
```

## Acceptance Criteria

- [ ] `_build_mount_adapters`, `ExceptionDispatchContext.with_overrides`, and `Worker.cgroup_quota` (plus `_cgroup_quota` `__slots__` entry and unused `CgroupQuota.detect()`) are deleted.
- [ ] `ruff`, `mypy`, `test_e2e.py`, `test_exception_policy.py`, and `test_runtime_tuning.py` pass cleanly.
