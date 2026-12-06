---
type: Task
id: "ch01-server-runtime:t17"
chapter_id: ch01-server-runtime
title: "Extract worker loop and move mount runners"
description: "Split Worker.run and Worker._process_batch into named private methods, and move _AsgiMountRunner, _instantiate_mount_runners, and _build_mount_adapters from server/worker.py to server/_mounts.py."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch01-server-runtime:t12"
read_set:
  - "src/py/vertebra/server/worker.py::Worker.run"
  - "src/py/vertebra/server/worker.py::Worker._process_batch"
  - "src/py/vertebra/server/worker.py::_AsgiMountRunner"
  - "src/py/vertebra/server/worker.py::_instantiate_mount_runners"
  - "src/py/vertebra/server/worker.py::_build_mount_adapters"
  - "src/py/vertebra/server/_mounts.py"
files:
  - src/py/vertebra/server/worker.py
  - src/py/vertebra/server/_mounts.py
  - src/py/tests/unit/server/test_lazy_mounts.py
  - src/py/tests/unit/server/test_asgi.py
tests:
  - src/py/tests/unit/server
estimated_loc: 600
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T06:22:00Z"
last_verified_commit: c111e2ea
last_reviewed_commit: null
verification_evidence: "Worker.run 32 LOC, Worker._process_batch 79 LOC, mount runners moved to _mounts.py, pytest/ruff/mypy/pyright exit 0"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T06:22:00Z"
commit: c111e2ea
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md
    title: "Scout file organization section"
tags:
  - server
  - layout
  - refactor
---

# Extract worker loop and move mount runners

## Objective & Scope Boundary

`Worker.run` is about 240 lines and `Worker._process_batch` about 190 [^scout]. Extract named private methods and move the mount runner code next to `server/_mounts.py`. Class: `equivalent`. Pure move plus method extraction; no logic edits.

## Bounded Read Manifest

- `src/py/vertebra/server/worker.py` after `t12`: `Worker.run`, `Worker._process_batch`, `_AsgiMountRunner`, `_instantiate_mount_runners`, `_build_mount_adapters`, `__all__`.
- `src/py/vertebra/server/_mounts.py`.
- Importers: `git grep -n "_AsgiMountRunner\|_instantiate_mount_runners\|_build_mount_adapters" src`.

## Contracts & Edge Cases

- `Worker.run` splits into setup (handler compilation, per-route exception context pre-merge, loop pool, mounts, executor), the native batch loop, and shutdown. Each extracted method is a `Worker` private method placed after public methods.
- `Worker._process_batch` keeps reserved-id routing and mount dispatch; the merged sync and async native loop moves to `Worker._process_native_batch` (the call is per batch, not per request, and keeps the sync-native result ladder inline inside the loop).
- Move `_AsgiMountRunner`, `_instantiate_mount_runners`, and `_build_mount_adapters` to `server/_mounts.py`. Drop them from `worker.py::__all__`; `__all__` keeps `Worker`, `WorkerStartupError`, and `run_worker`.
- If `_mounts.py` importing `_resolve_asgi_batch_timeout` from `_dispatch.py` creates a cycle, move the timeout resolver and `_DEFAULT_ASGI_BATCH_TIMEOUT_SECONDS` to `_mounts.py` too.
- Update test imports.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Server suite | `src/py/tests/unit/server` | Same pass count |
| Sharded ASGI mount | `EventLoopPool(size=2)` with a mount | `_AsgiMountRunner` from `_mounts.py` used |
| Size | `Worker.run`, `Worker._process_batch` | Each under 100 lines |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/server -q --tb=short
make bench-micro
```

Run `make bench-micro` before the edit and after it, and record the `dispatch_compiled_batch` and `dispatch_compiled_async_batch` results in `verification_evidence`.

## Acceptance Criteria

- `worker.py::__all__` lists no private name.
- `Worker.run` and `Worker._process_batch` are each under 100 lines.
- The server suite passes and `make bench-micro` shows no regression.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout file organization section.
