---
type: Task
id: "hot-path-debloat:ch01:t02"
chapter_id: ch01-tasks-and-queues
title: "Implement native _RequestTask and remove task workarounds"
description: "Replace SteppedCoroutine with RequestTask and RequestTaskScope so every async request runs inside a current asyncio task from step 1, fixing FastAPI and Starlette BaseHTTPMiddleware 500s, and remove task-promotion workarounds."
status: stable
worksheet_format: compact
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "hot-path-debloat:ch01:t01"
read_set:
  - "src/rs/vertebra-py/src/asgi/batch.rs:340-790"
  - "src/rs/vertebra-py/src/rsgi/http.rs:1160-1260"
  - "src/rs/vertebra-py/src/asgi/mod.rs"
  - "src/rs/vertebra-py/src/lib.rs"
  - "src/py/vertebra/server/loops.py:220-360"
  - "src/py/vertebra/server/loops.py:625-725"
  - "src/py/vertebra/server/loops.py:945-970"
  - "src/py/vertebra/server/worker/runner.py:880-960"
  - "src/py/vertebra/utils/lifecycle.py:1-120"
files:
  - src/rs/vertebra-py/src/asgi/request_task.rs
  - src/rs/vertebra-py/src/asgi/batch.rs
  - src/rs/vertebra-py/src/asgi/mod.rs
  - src/rs/vertebra-py/src/rsgi/http.rs
  - src/rs/vertebra-py/src/lib.rs
  - src/py/vertebra/_vertebra.pyi
  - src/py/vertebra/server/loops.py
  - src/py/vertebra/server/worker/runner.py
  - src/py/vertebra/utils/lifecycle.py
  - src/py/vertebra/agent/core/context.py
  - src/py/vertebra/agent/a2a/routes.py
  - src/py/vertebra/agent/mcp/routes.py
  - src/py/vertebra/agent/a2a/service/streaming.py
  - src/py/vertebra/extensions/grpc/registry.py
  - src/py/vertebra/framework/routing/grpc.py
  - tools/benchmarks/apps/db/core.py
  - tools/benchmarks/apps/db/postgres.py
  - tools/benchmarks/apps/data_native.py
  - tools/benchmarks/apps/_db_orm_drivers.py
tests:
  - src/py/tests/integration/server/test_vertebra_server.py
  - src/py/tests/unit/ffi/test_ffi.py
  - src/py/tests/unit/server/test_worker.py
  - src/py/tests/unit/agent/core/test_context.py
  - src/py/tests/unit/agent/mcp/test_native_mount.py
estimated_loc: 750
plan_revision: 1
plan_commit: 6c2bf6a
state_revision: 1
claimed_by: null
claimed_at: null
commit: 167052ec0
sources:
  - id: asgi-batch
    resource: repo:src/rs/vertebra-py/src/asgi/batch.rs::drive_asgi_batch
    title: "Native, ASGI, and RSGI coroutine batch drivers"
tags:
  - runtime
  - pyo3
  - asyncio
---

# Implement native _RequestTask and remove task workarounds

## Objective & Scope Boundary
Replace `SteppedCoroutine` with native `_RequestTask` (`RequestTask`, `RequestTaskScope`) across native, ASGI, and RSGI batch drivers so every async handler runs inside a current task from step 1, and remove in-tree task-promotion workarounds.[^asgi-batch]

## Bounded Read Manifest
- `src/rs/vertebra-py/src/asgi/batch.rs:340-790`
- `src/rs/vertebra-py/src/rsgi/http.rs:1160-1260`
- `src/rs/vertebra-py/src/lib.rs`
- `src/py/vertebra/server/loops.py`
- `src/py/vertebra/server/worker/runner.py`
- `src/py/vertebra/utils/lifecycle.py`

## Contracts & Edge Cases
- `_RequestTask` implements the full `asyncio.Task` duck-type surface (`cancel`, `cancelling`, `uncancel`, `done`, `cancelled`, `result`, `exception`, `add_done_callback`, `remove_done_callback`, `get_loop`, `get_coro`, `get_context`, `get_name`, `set_name`, `get_stack`, `print_stack`, `__await__`, `_asyncio_future_blocking`, `_must_cancel`, `_fut_waiter`, `weakref`, cyclic GC `__traverse__`/`__clear__`).
- Reuse a task within a batch only when `not cfg!(Py_GIL_DISABLED)`, `Py_REFCNT <= 2`, `tp_weaklistoffset` head is null, callbacks empty, name unset, and cancel state untouched; otherwise complete and run callbacks.
- On Python >=3.14, `_swap_current_task` rejects non-running loops; run non-running batches inside `loop.run_until_complete(...)`.
- Register with `asyncio.tasks._register_task` only on suspension and unregister on completion; track in-flight count in Rust for `LameDuckController`.
- Delete `src/rs/vertebra-py/src/asgi/stepped.rs` and remove `_is_stepped_coroutine_type`, `_stepped_task_hooks`, `enter_request_task`, `_promote_unary_task`, `_ensure_task`, `ensure_task_context`, and the missing-task branch in `follow_updates`.

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| FastAPI / Starlette middleware | `@app.middleware("http")` and `BaseHTTPMiddleware` on embedded & shm | HTTP 200 on every request |
| Task primitives before wait | `asyncio.timeout`, `TaskGroup`, `anyio.fail_after`, cancel, disconnect | All succeed without `NoEventLoopError` |
| Reuse isolation | Non-suspending handlers setting weakref key, name, done callback | Zero leakage to next request; all done callbacks fire |
| Cyclic GC | Unfinished self-referential `_RequestTask` | Collected by `gc.collect()` |

## Verification
- `make dev && make stubtest`
- `uv run --no-sync pytest src/py/tests/unit/ffi/test_ffi.py src/py/tests/unit/server/test_worker.py src/py/tests/integration/server/test_vertebra_server.py -q`

## Acceptance Criteria
- [x] `_RequestTask` drives native, ASGI, and RSGI batches with zero middleware 500s and zero reuse leaks.
- [x] All workarounds removed and unit + integration tests pass.
