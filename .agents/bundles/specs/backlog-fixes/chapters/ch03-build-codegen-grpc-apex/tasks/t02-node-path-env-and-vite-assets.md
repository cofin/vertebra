---
type: Task
id: "ch03:t02"
chapter_id: ch03-build-codegen-grpc-apex
title: "Issue #452 (part 1): Add shared NODE_PATH builder in executor and wire Vite/SPA asset runners"
description: "Provide build_node_path_env in vertebra.build.executor and apply it in _vite.py and spa.py while preserving caller NODE_PATH entries."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/build/executor.py:1-25"
  - "src/py/vertebra/build/executor.py:199-205"
  - "src/py/vertebra/build/_vite.py:70-95"
  - "src/py/vertebra/build/_vite.py:208-224"
  - "src/py/vertebra/build/spa.py:454-472"
  - "src/py/tests/unit/build/test_tauri_target_and_executor.py:450-502"
files:
  - src/py/vertebra/build/executor.py
  - src/py/vertebra/build/_vite.py
  - src/py/vertebra/build/spa.py
tests:
  - src/py/tests/unit/build/test_tauri_target_and_executor.py
estimated_loc: 70
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: build-executor
    resource: repo:src/py/vertebra/build/executor.py::build_exec_argv
    title: "JS package manager and execution environment helpers"
tags:
  - build
  - assets
  - vite
completed_at: 2026-12-16T00:58:58Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve the shared helper and asset-runner portion of GitHub issue `#452`. Extract `build_node_path_env` into `src/py/vertebra/build/executor.py`, reuse it from `src/py/vertebra/build/spa.py`, and pass the resulting `NODE_PATH` environment into `DevServerProcess.start` and `run_vite_build` in `src/py/vertebra/build/_vite.py`.

## Bounded Read Manifest

- `src/py/vertebra/build/executor.py:1-25` — module exports and imports.
- `src/py/vertebra/build/executor.py:199-205` — `_resolve_frontend_dir` helper for resolving configured `frontend_root` from `pyproject.toml`.
- `src/py/vertebra/build/_vite.py:70-95` — `DevServerProcess.start` subprocess launch environment.
- `src/py/vertebra/build/_vite.py:208-224` — `run_vite_build` subprocess invocation.
- `src/py/vertebra/build/spa.py:454-472` — existing `_bun_env(frontend_root)` logic to unify.
- `src/py/tests/unit/build/test_tauri_target_and_executor.py:450-502` — executor unit tests.

## Contracts & Edge Cases

- `build_node_path_env(frontend_root: Path, *, extra_env: Mapping[str, str] | None = None, base_env: Mapping[str, str] | None = None) -> dict[str, str] | None`:
  - Resolves `resolved_root = _resolve_frontend_dir(frontend_root)` (idempotent when `frontend_root` has no `pyproject.toml`, and resolves `frontend_root` from `pyproject.toml` when callers pass a root `project_dir`) and checks `node_modules = resolved_root / "node_modules"`.
  - When `node_modules.is_dir()` is False and `extra_env is None`, returns `None` (matching `_bun_env` behavior when no `node_modules` exists and no extra env is needed).
  - When `node_modules.is_dir()` is True, builds a copy of `base_env or os.environ`, prepends `str(node_modules)` first on `NODE_PATH`, and preserves any non-empty existing entries from `NODE_PATH` without duplicating `str(node_modules)`.
  - Merges `extra_env` when provided (returning a full env dict even when `node_modules` is absent so `DevServerProcess.start` keeps `BROWSER="none"` and `PORT`).
- Export `build_node_path_env` in `executor.__all__`.
- Update `spa._bun_env(frontend_root)` to call `build_node_path_env(frontend_root)`.
- Update `DevServerProcess.start` and `run_vite_build` to pass `env=build_node_path_env(...)`.

## Test Matrix

- Add `@pytest.mark.parametrize` tests in `test_tauri_target_and_executor.py` covering `build_node_path_env` with missing `node_modules`, present `node_modules`, a root `project_dir` whose `pyproject.toml` configures `frontend_root = "frontend"` (verifying `frontend/node_modules` is resolved), existing caller `NODE_PATH` entries (preserving order with project `node_modules` first and deduplicating), and `DevServerProcess.start` / `run_vite_build` subprocess `env` propagation.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/build/executor.py src/py/vertebra/build/_vite.py src/py/vertebra/build/spa.py src/py/tests/unit/build/test_tauri_target_and_executor.py && uv run --no-sync mypy src/py/vertebra/build/executor.py src/py/vertebra/build/_vite.py src/py/vertebra/build/spa.py src/py/tests/unit/build/test_tauri_target_and_executor.py && uv run --no-sync pytest src/py/tests/unit/build/test_tauri_target_and_executor.py src/py/tests/unit/build/test_spa_export.py -q --tb=short
```

## Acceptance Criteria

- [ ] `build_node_path_env` prepends `<frontend_root>/node_modules` ahead of caller `NODE_PATH` entries and merges `extra_env`.
- [ ] `_vite.py` and `spa.py` use `build_node_path_env` without mutating `os.environ`.
- [ ] `test_tauri_target_and_executor.py` and `test_spa_export.py` pass cleanly.
