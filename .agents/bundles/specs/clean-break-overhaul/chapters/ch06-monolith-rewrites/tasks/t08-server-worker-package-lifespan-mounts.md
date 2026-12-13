---
type: Task
id: "ch06:t08"
chapter_id: ch06-monolith-rewrites
title: "Convert server/worker.py into server/worker/{__init__,lifespan,mounts,runner}.py"
description: "Convert server/worker.py into the server/worker package by extracting lifespan management and mount orchestration into dedicated submodules, keeping vertebra.server.worker exports identical, and retargeting test monkeypatches and lifespan global lookups to worker.runner and worker.lifespan."
worksheet_format: compact
status: stable
state: in_progress
priority: high
verification_strategy: characterization
depends_on:
  - "ch06:t07"
read_set:
  - "src/py/vertebra/server/worker.py:125-260"
  - "src/py/vertebra/server/worker.py:565-686"
  - "src/py/vertebra/server/worker.py:1470-1670"
  - "src/py/vertebra/server/worker.py:1755-1920"
  - "src/py/tests/unit/server/test_worker.py:305-365"
  - "src/py/tests/unit/server/test_worker.py:975-1065"
  - "src/py/tests/unit/server/test_worker.py:1405-1420"
  - "src/py/tests/unit/server/test_platform.py:278-290"
  - "src/py/tests/unit/cli/test_cli_commands.py:712-724"
  - "src/py/tests/unit/cli/test_run_with_workers.py:220-272"
  - "src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py:1104-1116"
files:
  - src/py/vertebra/server/worker.py
  - src/py/vertebra/server/worker/__init__.py
  - src/py/vertebra/server/worker/lifespan.py
  - src/py/vertebra/server/worker/mounts.py
  - src/py/vertebra/server/worker/runner.py
tests:
  - src/py/tests/unit/cli/test_cli_commands.py
  - src/py/tests/unit/cli/test_run_with_workers.py
  - src/py/tests/unit/ffi/test_request_url_for.py
  - src/py/tests/unit/framework/test_response_content_type.py
  - src/py/tests/unit/server/test_discovery_documents.py
  - src/py/tests/unit/server/test_dispatch.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/server/test_lazy_mounts.py
  - src/py/tests/unit/server/test_platform.py
  - src/py/tests/unit/server/test_worker.py
  - src/py/tests/unit/server/test_worker_exceptions.py
  - src/py/tests/unit/server/test_worker_websocket_routes.py
  - src/py/tests/unit/server/test_wsgi_adaptive_pool.py
estimated_loc: 280
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: server-worker
    resource: "repo:src/py/vertebra/server/worker.py::Worker"
    title: "Worker loop and mount orchestration monolith"
tags:
  - refactoring
  - python
  - server
  - modularity
---

# Task ch06:t08 — Convert server/worker.py into server/worker/{__init__,lifespan,mounts,runner}.py

## Objective & Scope Boundary

Convert `src/py/vertebra/server/worker.py` into a same-name package `src/py/vertebra/server/worker/` by deleting `worker.py`, extracting `lifespan.py`, `mounts.py`, `runner.py`, and `__init__.py`, and retargeting test `monkeypatch.setattr` hooks and private-global reads from `vertebra.server.worker` to the defining submodules (`worker.runner` and `worker.lifespan`)[^server-worker]. Same-name package conversion preserves `vertebra.server.worker` for `src/rs/vertebra-http/src/main.rs:551`, `cli/workers.py`, `supervisor/_worker.py`, `server/__init__.py`, and `testing/`. Runtime setup/shutdown extraction follows in `ch06:t09`.

## Bounded Read Manifest

- `src/py/vertebra/server/worker.py:125-260` — `__all__`, `Worker.__slots__`, and `Worker.__init__`.
- `src/py/vertebra/server/worker.py:565-686` — `_enter_mount_lifespans` and `_build_mount_runners`.
- `src/py/vertebra/server/worker.py:1470-1670` — `run_worker`, `_SHARED_LIFESPANS_LOCK`, `_SHARED_LIFESPANS`, `_SharedLifespanLoop`, `_SharedLifespanEntry`, `_enter_vertebra_lifespan`, `_run_on_loop`, `_enter_shared_lifespan`, `_enter_asgi_lifespans`.
- `src/py/vertebra/server/worker.py:1755-1920` — `_resolve_mounts`, `_collect_mount_tree`, `_WebSocketMountTarget`, `_describe_mounted_app`, `_collect_websocket_targets`.
- `src/py/tests/unit/server/test_worker.py`, `test_platform.py`, `test_cli_commands.py`, `test_run_with_workers.py`, `test_hotpath_dispatch_and_freethreaded.py` — monkeypatch sites and private lifespan global reads.

## Contracts & Edge Cases

- `src/py/vertebra/server/worker/lifespan.py`:
  - Own `_SHARED_LIFESPANS_LOCK`, `_SHARED_LIFESPANS`, `_SharedLifespanLoop`, `_SharedLifespanEntry`, `_enter_vertebra_lifespan`, `_run_on_loop`, `_enter_shared_lifespan`, and `_enter_asgi_lifespans` (which invokes `enter_litestar_server_lifespan`).
- `src/py/vertebra/server/worker/mounts.py`:
  - Own `_WebSocketMountTarget`, `_resolve_mounts`, `_collect_mount_tree`, `_describe_mounted_app`, `_collect_websocket_targets`, `enter_mount_lifespans`, and `build_mount_runners` (preserving `ch01` flattened mounted-route handling and `ch04` native mount hooks).
- `src/py/vertebra/server/worker/runner.py`:
  - Own `Worker` (with explicit `__slots__`, delegating lifespan and mount logic to `lifespan.py` and `mounts.py`), `run_worker`, and temporarily retain `_WorkerRuntime` plus setup/shutdown/middleware helpers until `ch06:t09`.
- `src/py/vertebra/server/worker/__init__.py`:
  - Declare `__all__ = ("Worker", "WorkerStartupError", "run_worker")` and re-export `_build_exception_context` and `_resolve_app_middlewares` for `testing/` callers.
- Retarget test monkeypatches and private-global reads across all 13 affected test files:
  - `src/py/tests/unit/cli/test_cli_commands.py:717-718` and `src/py/tests/unit/cli/test_run_with_workers.py:224-225,266-267,828-829,862-863`: retarget `"vertebra.server.worker.get_request_notify_fd"` and `"vertebra.server.worker.get_batch"` to `"vertebra.server.worker.runner.*"`.
  - `src/py/tests/unit/server/test_platform.py:281,283-284,369`: retarget `"vertebra.server.worker.EventLoopRecorder"`, `get_request_notify_fd`, `get_batch`, and `import_optional` to `"vertebra.server.worker.runner.*"` (runtime hooks move to `worker.runtime` in `ch06:t09`).
  - `src/py/tests/unit/server/test_worker.py`: retarget all loop/batch/driver/submit/`Worker`/`init_transport`/`resolve_loop_shards`/`ThreadPoolExecutor` patches on `worker` or `server_worker_module` to `vertebra.server.worker.runner` (keep line 1057 `monkeypatch.setattr(server_worker_module, "run_worker", ...)` targeting `vertebra.server.worker` because `supervisor/_worker.py` imports `run_worker` from the package root); retarget lines 1411–1412 (`worker._SHARED_LIFESPANS_LOCK`, `worker._SHARED_LIFESPANS`) to `vertebra.server.worker.lifespan`.
  - `src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py`: retarget line 1108 (`from vertebra.server.worker import _enter_shared_lifespan`) to `from vertebra.server.worker.lifespan import _enter_shared_lifespan`, and retarget all `worker_mod` monkeypatches (lines 456–461, 512–518, 566–569, 610–616, 1213–1217, 1417–1420) to `vertebra.server.worker.runner`.
  - `src/py/tests/unit/server/test_worker_exceptions.py:133-136`, `src/py/tests/unit/server/test_worker_websocket_routes.py:40-41,110-111,182-184`, `src/py/tests/unit/server/test_lazy_mounts.py:312,525,541,562,586,628-629,671,699,724-725`, `src/py/tests/unit/server/test_discovery_documents.py:191,377,381,407-410`, `src/py/tests/unit/server/test_dispatch.py:1054`, `src/py/tests/unit/ffi/test_request_url_for.py:193-194`, and `src/py/tests/unit/framework/test_response_content_type.py:225,306-307`: retarget `worker` / `worker_mod` / `worker_module` patches to `vertebra.server.worker.runner`.
  - `src/py/tests/unit/server/test_wsgi_adaptive_pool.py:307-309,319`: retarget `shutdown_wsgi_executor`, `init_transport`, and `get_request_notify_fd` to `vertebra.server.worker.runner` and `enter_litestar_server_lifespan` (line 319) to `vertebra.server.worker.lifespan`.
- Delete `src/py/vertebra/server/worker.py` in the same step so Python never sees both file and package.
- Zero inline `#` comments, top-level grouped imports, sorted `__all__` tuples.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Same-name package exports | Import `Worker`, `WorkerStartupError`, `run_worker`, `_build_exception_context`, `_resolve_app_middlewares` from `vertebra.server.worker` | All resolve cleanly without production caller changes |
| All 13 worker-patching test suites | Run all worker, CLI, platform, FFI, hotpath, mount, and response-content-type suites | Every monkeypatch and shared-lifespan check passes |
| Static lint and types | Run `ruff check`, `mypy`, and `pyright` on `src/py/vertebra/server/worker/` | Zero errors |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/server/worker/
uv run --no-sync mypy src/py/vertebra/server/worker/
uv run --no-sync pyright src/py/vertebra/server/worker/
uv run --no-sync pytest src/py/tests/unit/server/test_worker.py src/py/tests/unit/server/test_worker_exceptions.py src/py/tests/unit/server/test_worker_websocket_routes.py src/py/tests/unit/server/test_lazy_mounts.py src/py/tests/unit/server/test_discovery_documents.py src/py/tests/unit/server/test_wsgi_adaptive_pool.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/server/test_dispatch.py src/py/tests/unit/server/test_platform.py src/py/tests/unit/cli/test_cli_commands.py src/py/tests/unit/cli/test_run_with_workers.py src/py/tests/unit/ffi/test_request_url_for.py src/py/tests/unit/framework/test_response_content_type.py -q --tb=short
```

## Acceptance Criteria

- `src/py/vertebra/server/worker.py` is replaced by `src/py/vertebra/server/worker/{__init__,lifespan,mounts,runner}.py`.
- All public and internal `vertebra.server.worker` imports resolve identically and all 13 test suites retarget monkeypatches and private-global reads to `worker.runner` and `worker.lifespan`.
- `ruff`, `mypy`, `pyright`, and all 13 targeted test suites pass.
