---
type: Task
id: "ch02:t04"
chapter_id: ch02-framework
title: "Update __file__-relative depths, boundary test, and verify Chapter 02"
description: "Update __file__-relative parent depths in framework/frontend/vite.py and framework/frontend/dev.py with fallback unit tests, update test_app.py lazy-submodule expectations and test_import_boundaries.py Valkey path, verify zero old paths and underscore leaks, and run Chapter 02 checks."
worksheet_format: compact
status: draft
state: completed
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch02:t03"
read_set:
  - "src/py/vertebra/framework/vite.py:339-352"
  - "src/py/vertebra/framework/dev.py:18-25"
  - "src/py/tests/unit/framework/test_app.py:1553-1559"
  - "src/py/tests/unit/framework/test_vite.py:1-60"
  - "src/py/tests/unit/framework/test_dev_middleware.py:1-60"
  - "src/py/tests/unit/test_import_boundaries.py:79-83"
  - "pyproject.toml:419-422"
files:
  - src/py/vertebra/framework/frontend/vite.py
  - src/py/vertebra/framework/frontend/dev.py
tests:
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/framework/test_vite.py
  - src/py/tests/unit/framework/test_dev_middleware.py
  - src/py/tests/unit/test_import_boundaries.py
estimated_loc: 60
plan_revision: 2
plan_commit: "85a6ab7"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ed33e760
sources:
  - id: ch02-spec
    resource: "repo:.agents/bundles/specs/python-module-layout/chapters/ch02-framework/spec.md"
    title: "Chapter 02 framework reorganization specification"
  - id: framework-vite
    resource: "repo:src/py/vertebra/framework/vite.py::get_vertebra_client_path"
    title: "Vite client path resolver"
  - id: framework-dev
    resource: "repo:src/py/vertebra/framework/dev.py::_CLIENT_SRC"
    title: "Dev middleware client source path"
  - id: framework-app-tests
    resource: "repo:src/py/tests/unit/framework/test_app.py"
    title: "Framework lazy-export tests"
  - id: import-boundaries-test
    resource: "repo:src/py/tests/unit/test_import_boundaries.py"
    title: "Valkey queue import-boundary test"
tags:
  - python-layout
  - relative-paths
  - verification
completed_at: 2026-12-15T04:04:28Z
blocked_reason: null
---

# `ch02:t04` — Update `__file__`-relative depths, boundary test, and verify Chapter 02

## Objective & Scope Boundary

Fix the `__file__`-relative parent depths in `src/py/vertebra/framework/frontend/vite.py`[^framework-vite] and `src/py/vertebra/framework/frontend/dev.py`[^framework-dev] after moving both modules one directory deeper, and add unit test coverage in `test_vite.py` and `test_dev_middleware.py`. Update `test_framework_package_lazy_submodule_exports` in `test_app.py`[^framework-app-tests] for `realtime_auth` and `vite`, and verify `src/py/tests/unit/test_import_boundaries.py`[^import-boundaries-test] and `pyproject.toml` paths. Leave `framework/assets/` and `framework/_welcome.py` untouched. Run `ruff check --fix`, confirm zero remaining old `framework/` paths and zero cross-directory underscore leaks via `rewrite_layout.py --check`, and pass the Chapter 02 verification suite[^ch02-spec].

## Bounded Read Manifest

- `src/py/vertebra/framework/vite.py:339-352` — `get_vertebra_client_path` computing `module_dir = Path(__file__).resolve().parent.parent`.
- `src/py/vertebra/framework/dev.py:18-25` — `_CLIENT_SRC` computing `Path(__file__).resolve().parents[3] / "ts" / "vertebra-client" / "src"`.
- `src/py/tests/unit/framework/test_app.py:1553-1559` — `test_framework_package_lazy_submodule_exports` comparing `getattr(framework_pkg, submodule_name)` against `importlib.import_module(...)`.
- `src/py/tests/unit/framework/test_vite.py:1-60` and `src/py/tests/unit/framework/test_dev_middleware.py:1-60` — Existing Vite and dev middleware test suites.
- `src/py/tests/unit/test_import_boundaries.py:79-83` — `test_valkey_queue_backend_does_not_import_redis` referencing `framework/queues/valkey.py` and `vertebra.framework.queues.redis`.
- `pyproject.toml:419-422` — Ruff `framework/di/core.py` per-file ignore.

## Contracts & Edge Cases

- **`src/py/vertebra/framework/frontend/vite.py`**[^framework-vite]:
  - Update `get_vertebra_client_path` from `module_dir = Path(__file__).resolve().parent.parent` to `module_dir = Path(__file__).resolve().parents[2]` so `bundled_path = module_dir / "client"` still resolves to `vertebra/client`.
  - Add a unit test in `src/py/tests/unit/framework/test_vite.py` that runs with a temporary `cwd` outside the repo root and asserts the bundled fallback path resolves under `vertebra/client`.
- **`src/py/vertebra/framework/frontend/dev.py`**[^framework-dev]:
  - Update `_CLIENT_SRC` from `Path(__file__).resolve().parents[3]` to `Path(__file__).resolve().parents[4]` so `_CLIENT_SRC` still resolves to `src/ts/vertebra-client/src`.
  - Add a unit test in `src/py/tests/unit/framework/test_dev_middleware.py` asserting `_CLIENT_SRC` resolves to `<repo_root>/src/ts/vertebra-client/src`.
- **General depth check**: Inspect the `__file__`-relative path list emitted by `rewrite_layout.py` for any other Chapter 02 file whose directory depth changed and fix each one.
- **`src/py/tests/unit/framework/test_app.py`**[^framework-app-tests]:
  - Update `test_framework_package_lazy_submodule_exports` to parametrize `(submodule_name, target_module)` pairs so `"realtime_auth"` resolves to `"vertebra.framework.realtime.auth"` and `"vite"` resolves to `"vertebra.framework.frontend.vite"` while `"auth"`, `"database"`, and `"storage"` keep `"vertebra.framework.<name>"`.
  - Leave `test_welcome_page_assets_shipped_in_package_data` unchanged because `framework/assets/` does not move.
- **`src/py/tests/unit/test_import_boundaries.py`**[^import-boundaries-test]:
  - Confirm `test_valkey_queue_backend_does_not_import_redis` reads `src/py/vertebra/framework/queues/backends/valkey.py` and forbids `"vertebra.framework.queues.backends.redis"` and `"redis"`, updating its docstring if the rewrite pass left the old path text.
- **Import consolidation, old-path check, and underscore-leak check**:
  - Run `uv run --no-sync ruff check --fix src/py tools` to merge duplicate imports created when `_types` and `_pipeline` converged into `pipeline`.
  - Run `rewrite_layout.py --chapter ch02-framework --check` to confirm zero remaining old Chapter 02 paths and zero cross-directory underscore leaks in finished packages (`server/`, `cli/`, `supervisor/`, `framework/`). Fix any leak exposed by a move in this chapter by dropping the underscore while keeping the stem (recorded in `move-map.json` and chapter notes), or record an open decision on a name clash.

## Test Matrix

- `test_vite.py` bundled fallback assertion and `test_dev_middleware.py` `_CLIENT_SRC` assertion pass against `framework/frontend/vite.py` and `framework/frontend/dev.py`.
- `test_framework_package_lazy_submodule_exports` in `src/py/tests/unit/framework/test_app.py` passes against the updated root exports, and `test_welcome_page_assets_shipped_in_package_data` passes unchanged.
- `test_valkey_queue_backend_does_not_import_redis` in `src/py/tests/unit/test_import_boundaries.py` passes against `queues/backends/valkey.py`.
- Full `src/py/tests/unit/framework` unit suite, Ruff, and strict Mypy pass with zero errors.

## Verification

```bash
uv run --no-sync ruff check --fix src/py tools
uv run --no-sync python .agents/scratch/rewrite_layout.py --chapter ch02-framework --check
uv run --no-sync ruff check src/py tools
uv run --no-sync mypy src/py/vertebra tools
uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py -q --tb=short
uv run --no-sync pytest src/py/tests/unit/framework -q --tb=short
```

## Acceptance Criteria

- `framework/frontend/vite.py` (`get_vertebra_client_path`) and `framework/frontend/dev.py` (`_CLIENT_SRC`) resolve their expected paths with unit test coverage in `test_vite.py` and `test_dev_middleware.py`.
- `framework/assets/` and `framework/_welcome.py` remain unchanged.
- `rewrite_layout.py --chapter ch02-framework --check` reports zero remaining old Chapter 02 paths and zero cross-directory underscore leaks in finished packages.
- `ruff check src/py tools`, `mypy src/py/vertebra tools`, `pytest src/py/tests/unit/test_import_boundaries.py -q --tb=short`, and `pytest src/py/tests/unit/framework -q --tb=short` all exit `0`.
