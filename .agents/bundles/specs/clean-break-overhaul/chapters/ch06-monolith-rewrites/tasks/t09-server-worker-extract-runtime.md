---
type: Task
id: "ch06:t09"
chapter_id: ch06-monolith-rewrites
title: "Extract server/worker/runtime.py from server/worker/runner.py"
description: "Move _WorkerRuntime, runtime setup and shutdown, loop telemetry, co-located queue resolution, exception context, and middleware resolution out of worker/runner.py into worker/runtime.py and retarget runtime monkeypatches in unit tests."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: characterization
depends_on:
  - "ch06:t08"
read_set:
  - "src/py/vertebra/server/worker/runner.py::Worker"
  - "src/py/vertebra/server/worker/__init__.py:1-60"
  - "src/py/tests/unit/cli/test_cli_commands.py:712-724"
  - "src/py/tests/unit/cli/test_run_with_workers.py:705-725"
  - "src/py/tests/unit/server/test_platform.py:278-290"
  - "src/py/tests/unit/server/test_platform.py:364-376"
  - "src/py/tests/unit/server/test_worker_websocket_routes.py:108-192"
files:
  - src/py/vertebra/server/worker/runner.py
  - src/py/vertebra/server/worker/runtime.py
  - src/py/vertebra/server/worker/__init__.py
tests:
  - src/py/tests/unit/cli/test_cli_commands.py
  - src/py/tests/unit/cli/test_run_with_workers.py
  - src/py/tests/unit/server/test_discovery_documents.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/server/test_lazy_mounts.py
  - src/py/tests/unit/server/test_platform.py
  - src/py/tests/unit/server/test_worker.py
  - src/py/tests/unit/server/test_worker_exceptions.py
  - src/py/tests/unit/server/test_worker_websocket_routes.py
  - src/py/tests/unit/server/test_wsgi_adaptive_pool.py
estimated_loc: 285
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 7db01c75
sources:
  - id: server-worker
    resource: "repo:src/py/vertebra/server/worker.py::_WorkerRuntime"
    title: "Worker runtime container and bootstrap helpers"
tags:
  - refactoring
  - python
  - server
  - modularity
---

# Task ch06:t09 — Extract server/worker/runtime.py from server/worker/runner.py

## Objective & Scope Boundary

Complete the `src/py/vertebra/server/worker/` decomposition by extracting `_WorkerRuntime` and all runtime setup, mount startup, shutdown, telemetry, co-located queue resolution, and middleware/exception-context helpers from `worker/runner.py` into `worker/runtime.py`, and retargeting runtime-level test monkeypatches from `worker.runner` to `worker.runtime`[^server-worker].

## Bounded Read Manifest

- `src/py/vertebra/server/worker/runner.py::Worker` — `_setup_runtime`, `_start_runtime_mounts`, `_shutdown_runtime`, `_attach_loop_telemetry`, `_loop_telemetry_enabled`, `_loop_telemetry_interval`, `_resolve_colocated_queue_service`, `_has_queue_service_dependency`, `_WorkerRuntime`, `_build_exception_context`, `_resolve_colocated_drain_timeout_s`, `_log_ws_future_error`, `_resolve_app_middlewares`.
- `src/py/vertebra/server/worker/__init__.py:1-60` — re-export bindings to point `_build_exception_context` and `_resolve_app_middlewares` to `runtime.py`.
- `src/py/tests/unit/cli/test_cli_commands.py:712-724` and `src/py/tests/unit/server/test_worker_websocket_routes.py:108-192` — `get_request_notify_fd` monkeypatches and direct `Worker._setup_runtime`/`_start_runtime_mounts`/`_shutdown_runtime` calls.
- `src/py/tests/unit/server/test_platform.py:278-290,364-376` and `src/py/tests/unit/cli/test_run_with_workers.py:705-725` — `EventLoopRecorder`, `import_optional`, `get_request_notify_fd`, and `Worker._loop_telemetry_interval` hooks.

## Contracts & Edge Cases

- `src/py/vertebra/server/worker/runtime.py`:
  - Own `_WorkerRuntime`, `setup_worker_runtime` (housing the sole `get_request_notify_fd()` call from `src/py/vertebra/server/worker.py:398`, plus `init_transport`, `resolve_loop_shards`, and `ThreadPoolExecutor`), `start_runtime_mounts`, `shutdown_worker_runtime` (calling `shutdown_wsgi_executor`), `attach_loop_telemetry` (calling `EventLoopRecorder` and `import_optional`), `_loop_telemetry_enabled`, `_loop_telemetry_interval`, `resolve_colocated_queue_service`, `_has_queue_service_dependency`, `_build_exception_context`, `_resolve_colocated_drain_timeout_s`, `_log_ws_future_error`, and `_resolve_app_middlewares` (calling `is_rust_offload_active`).
  - Preserve post-`ch01` discovery handler registration (`_DISCOVERY_HANDLER_ID`) and dropped sizing env vars.
- `src/py/vertebra/server/worker/runner.py`:
  - Retain `Worker` (dispatch loops `_run_batch_loop`, `_run_inline_event_loop`, `_process_batch`, `_process_native_batch`, reserved-handler routing for WebSocket/realtime/z-pages/discovery) and `run_worker`, dropping the now-unused `get_request_notify_fd` import once runtime setup moves to `worker/runtime.py`.
  - Keep `Worker._setup_runtime`, `Worker._start_runtime_mounts`, and `Worker._shutdown_runtime` as thin delegating methods calling `setup_worker_runtime(self)`, `start_runtime_mounts(self, runtime)`, and `shutdown_worker_runtime(self, runtime)` so tests invoking them directly (`src/py/tests/unit/server/test_worker.py:1487-1492`, `src/py/tests/unit/server/test_worker_websocket_routes.py:188-219`, `src/py/tests/unit/server/test_discovery_documents.py:241-246`, and `src/py/tests/unit/server/test_lazy_mounts.py:476-481`) continue working unchanged.
  - Keep `Worker._loop_telemetry_interval` as a `@staticmethod` delegating to `runtime._loop_telemetry_interval` and pass `interval_seconds=self._loop_telemetry_interval()` into `attach_loop_telemetry` so `src/py/tests/unit/cli/test_run_with_workers.py:719` (`monkeypatch.setattr(Worker, "_loop_telemetry_interval", ...)`) passes without edits.
- `src/py/vertebra/server/worker/__init__.py`:
  - Re-export `_build_exception_context` and `_resolve_app_middlewares` from `runtime.py` alongside `__all__ = ("Worker", "WorkerStartupError", "run_worker")`.
- Retarget runtime-owned test monkeypatches from `vertebra.server.worker.runner` to `vertebra.server.worker.runtime`:
  - All 49 `get_request_notify_fd` monkeypatch sites across 9 test files:
    - `src/py/tests/unit/cli/test_cli_commands.py` (`717`)
    - `src/py/tests/unit/cli/test_run_with_workers.py` (`224,266,828,862`)
    - `src/py/tests/unit/server/test_platform.py` (`283`)
    - `src/py/tests/unit/server/test_worker.py` (`81,140,309,357,413,476,517,587,641,691,788,831,881,935,981,1028,1239,1274,1302,1341,1392,1463,1508`)
    - `src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py` (`456,512,566,610,1213,1417`)
    - `src/py/tests/unit/server/test_discovery_documents.py` (`191,377`)
    - `src/py/tests/unit/server/test_lazy_mounts.py` (`312,525,541,562,586,628,671,699,724`)
    - `src/py/tests/unit/server/test_worker_websocket_routes.py` (`110,182`)
    - `src/py/tests/unit/server/test_wsgi_adaptive_pool.py` (`309`)
  - `EventLoopRecorder` and `import_optional` in `src/py/tests/unit/server/test_platform.py:281,369`.
  - `init_transport`, `resolve_loop_shards`, and `ThreadPoolExecutor` in `src/py/tests/unit/server/test_worker.py` (`82,141,474,518,588,642,692,832,882,980,1027,1029,1342,1393,1462,1509`), `src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py` (`457,513,567,611,1214,1418`), `src/py/tests/unit/server/test_discovery_documents.py` (`381`), and `src/py/tests/unit/server/test_wsgi_adaptive_pool.py` (`307,308` for `shutdown_wsgi_executor` and `init_transport`).
  - `is_rust_offload_active` in `src/py/tests/unit/server/test_lazy_mounts.py:725`.
- Zero inline `#` comments, strict layout compliance across all three files.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Worker startup, batch loop, telemetry, WebSocket routes, and shutdown | Run all 10 affected worker, WebSocket-route, platform, mount, pool, hotpath, and CLI test suites | All tests pass with identical runtime lifecycle behavior and zero `AttributeError` on `get_request_notify_fd` or direct `_setup_runtime`/`_start_runtime_mounts`/`_shutdown_runtime` calls |
| Strict typing and lint | Run `ruff check`, `mypy`, and `pyright` on `src/py/vertebra/server/worker/` | Zero errors |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/server/worker/
uv run --no-sync mypy src/py/vertebra/server/worker/
uv run --no-sync pyright src/py/vertebra/server/worker/
uv run --no-sync pytest src/py/tests/unit/server/test_worker.py src/py/tests/unit/server/test_worker_exceptions.py src/py/tests/unit/server/test_worker_websocket_routes.py src/py/tests/unit/server/test_platform.py src/py/tests/unit/server/test_lazy_mounts.py src/py/tests/unit/server/test_discovery_documents.py src/py/tests/unit/server/test_wsgi_adaptive_pool.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/cli/test_cli_commands.py src/py/tests/unit/cli/test_run_with_workers.py -q --tb=short
```

## Acceptance Criteria

- `src/py/vertebra/server/worker/` contains `__init__.py`, `runner.py`, `runtime.py`, `mounts.py`, and `lifespan.py`.
- `runner.py` focuses on `Worker` dispatch and reserved-request routing while retaining thin delegating `_setup_runtime`, `_start_runtime_mounts`, and `_shutdown_runtime` methods; `runtime.py` owns runtime setup, teardown, telemetry, and co-located queue helpers.
- All runtime-level test monkeypatches (including all 49 `get_request_notify_fd` sites across 9 test files) target `vertebra.server.worker.runtime` and all static checks plus 10 test suites pass.

Mount context and middleware resolution belong in mounts.py to avoid a cycle. Re-export the helpers for testing. The CLI consumes the runtime telemetry flag helper.
