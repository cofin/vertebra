---
type: Task
id: "ch02:t14"
chapter_id: ch02-shm-and-windows-ipc
title: "Default QueueBackendSettings and multi-worker vtb run topology to shm on Windows (#418)"
description: "Return 'shm' from _default_queue_backend_kind on win32, resolve 'shm' topology for workers > 1 on Windows in ServerLaunchEnv.to_environ, and verify cross-process SharedQueue and CLI env tests."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch02:t09"
  - "ch02:t10"
  - "ch02:t12"
read_set:
  - "src/py/vertebra/framework/queues/base.py:335-360"
  - "src/py/vertebra/cli/launch.py:353-385"
  - "src/py/tests/unit/framework/test_queue_backends_and_channels.py:933-954"
  - "src/py/tests/unit/cli/test_cli_commands.py:165-205"
files:
  - src/py/vertebra/framework/queues/base.py
  - src/py/vertebra/cli/launch.py
tests:
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/cli/test_cli_commands.py
estimated_loc: 115
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: cdb3f5bce
sources:
  - id: py-queues-base
    resource: "repo:src/py/vertebra/framework/queues/base.py::QueueBackendSettings"
    title: "QueueBackendSettings default kind contract"
  - id: py-launch
    resource: "repo:src/py/vertebra/cli/launch.py::ServerLaunchEnv"
    title: "CLI server launch topology resolution"
tags:
  - windows
  - queues
  - cli
  - shm
  - issue-418
completed_at: 2026-12-17T16:28:16Z
blocked_reason: null
---

## Objective & Scope Boundary

Complete the Python runtime default switches for GitHub issue `#418`: default `QueueBackendSettings.kind` to `"shm"` on Windows (`base.py`) and resolve `ServerLaunchEnv.to_environ` (`launch.py`) to `"shm"` topology when `workers > 1` on Windows (unless free-threaded Python), updating unit tests for both [^py-queues-base] [^py-launch].

Scope boundaries:
- Build atop `backlog-fixes` `ch08:t20` `QueueBackendSettings` fields (`kind`, `capacity`, `slot_bytes`, `spill_dir`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/base.py:335-360` — `_default_queue_backend_kind` and `QueueBackendSettings` [^py-queues-base]
- `src/py/vertebra/cli/launch.py:353-385` — `ServerLaunchEnv.to_environ` topology selection [^py-launch]
- `src/py/tests/unit/framework/test_queue_backends_and_channels.py:933-954` — `test_queue_backend_settings_default_kind_by_platform`
- `src/py/tests/unit/cli/test_cli_commands.py:165-205` — `vtb run` topology env tests

## Contracts & Edge Cases

1. **`src/py/vertebra/framework/queues/base.py`**:
   - Update `_default_queue_backend_kind()` (or `QueueBackendSettings.kind` default) to return `"shm"` across all platforms (`"linux"`, `"darwin"`, `"win32"`), updating its docstring accordingly.
2. **`src/py/vertebra/cli/launch.py`**:
   - In `ServerLaunchEnv.to_environ`, remove `and os.name == "posix"` from the `raw_topology in {"", "auto"}` condition so `effective_workers > 1 and not is_free_threaded_runtime()` selects `resolved_topology = "shm"` on Windows as well as POSIX.
3. **`src/py/tests/unit/framework/test_queue_backends_and_channels.py`**:
   - Update `test_queue_backend_settings_default_kind_by_platform` to assert `"shm"` (and `SharedQueueBackend` on `QueueService()`) across `"linux"`, `"darwin"`, and `"win32"`.
   - Add a `multiprocessing.get_context("spawn")` cross-process `SharedQueueBackend` enqueue/dequeue/ack test so cross-process `SharedQueue` behavior is exercised on both POSIX and Windows.
4. **`src/py/tests/unit/cli/test_cli_commands.py`**:
   - Add a test verifying `ServerLaunchEnv(app_path="demo:app", host="127.0.0.1", port=8000, workers=2).to_environ()` resolves `VERTEBRA_TOPOLOGY="shm"` when `os.name == "nt"` (and `VERTEBRA_TOPOLOGY="embedded"` when `workers=1`).

## Test Matrix

- `src/py/tests/unit/framework/test_queue_backends_and_channels.py`: Platform default `"shm"` check and spawned cross-process `SharedQueueBackend` round-trip.
- `src/py/tests/unit/cli/test_cli_commands.py`: Windows `ServerLaunchEnv` `auto` topology resolution for single-worker vs multi-worker runs.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/framework/queues/base.py src/py/vertebra/cli/launch.py src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/cli/test_cli_commands.py`
- `uv run --no-sync mypy src/py/vertebra/framework/queues/base.py src/py/vertebra/cli/launch.py`
- `uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/cli/test_cli_commands.py -q --tb=short`

## Acceptance Criteria

- `QueueBackendSettings` defaults to `"shm"` on `win32` and `ServerLaunchEnv` selects `"shm"` for multi-worker `vtb run` on Windows.
- Ruff, Mypy, and targeted pytest suites pass.

## Notes & Discoveries

- Removed unused `import sys` in `src/py/vertebra/framework/queues/base.py` after simplifying `_default_queue_backend_kind()` to return `"shm"` across all platforms.
- Verification ran on a Linux host; Windows-specific `win32`/`nt` code paths for `QueueBackendSettings()` and `ServerLaunchEnv.to_environ()` were exercised via `sys.platform` and `os.name` monkeypatching and remain unexecuted on native Windows pending CI.
