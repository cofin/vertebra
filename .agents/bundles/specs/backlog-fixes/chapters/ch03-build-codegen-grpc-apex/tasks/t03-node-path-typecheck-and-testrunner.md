---
type: Task
id: "ch03:t03"
chapter_id: ch03-build-codegen-grpc-apex
title: "Issue #452 (part 2): Wire NODE_PATH into typecheck and testrunner"
description: "Pass project node_modules on NODE_PATH to tsgo typecheck and bun/node JS test runner subprocesses."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch03:t01"
  - "ch03:t02"
read_set:
  - "src/py/vertebra/build/typecheck.py:294-331"
  - "src/py/vertebra/build/testrunner.py:152-208"
  - "src/py/vertebra/build/testrunner.py:282-307"
  - "src/py/tests/unit/build/test_js_test_runner.py:177-224"
files:
  - src/py/vertebra/build/typecheck.py
  - src/py/vertebra/build/testrunner.py
tests:
  - src/py/tests/unit/build/test_typecheck.py
  - src/py/tests/unit/build/test_js_test_runner.py
estimated_loc: 80
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: build-typecheck
    resource: repo:src/py/vertebra/build/typecheck.py::run_typecheck
    title: "Managed tsgo runner"
  - id: build-testrunner
    resource: repo:src/py/vertebra/build/testrunner.py::run_js_test_suite
    title: "JS test runner dispatch"
tags:
  - build
  - typecheck
  - testrunner
completed_at: 2026-12-16T01:04:07Z
blocked_reason: null
---

## Objective & Scope Boundary

Complete GitHub issue `#452` by passing `env=build_node_path_env(frontend_root)` into `run_typecheck` in `src/py/vertebra/build/typecheck.py` and into `_run_subprocess_runner` in `src/py/vertebra/build/testrunner.py`. Also verify `NODE_PATH` propagation when `frontend_root` differs from `project_dir` and when caller `NODE_PATH` already has entries.

## Bounded Read Manifest

- `src/py/vertebra/build/typecheck.py:294-331` — `run_typecheck` subprocess call.
- `src/py/vertebra/build/testrunner.py:152-208` — `run_js_test_suite` runner dispatch.
- `src/py/vertebra/build/testrunner.py:282-307` — `_run_subprocess_runner` helper.
- `src/py/tests/unit/build/test_js_test_runner.py:177-224` — subprocess `cwd` test structure.

## Contracts & Edge Cases

- `run_typecheck` computes `env = build_node_path_env(frontend_root)` and passes `env=env` to `subprocess.run(...)`.
- `_run_subprocess_runner` accepts `env: Mapping[str, str] | None = None` and passes `env=env` to `subprocess.run(...)`; `run_js_test_suite` passes `env=build_node_path_env(frontend_root)` for both `"bun"` and `"node"` runners.
- When `runner == "native"`, `runner_cwd = frontend_root` already roots QuickJS `node_modules` lookup at `frontend_root / "node_modules"`; keep `_resolve_client_aliases` intact and do not mutate `os.environ`.

## Test Matrix

- In `test_typecheck.py`, add a parametrized test verifying `run_typecheck` injects `<frontend_root>/node_modules` ahead of existing `NODE_PATH` entries in the child environment while leaving `os.environ["NODE_PATH"]` unmodified.
- In `test_js_test_runner.py`, add a parametrized test (`("bun", ...)` and `("node", ...)`) verifying child test processes receive `NODE_PATH` starting with `<frontend_root>/node_modules` followed by caller `NODE_PATH` entries.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/build/typecheck.py src/py/vertebra/build/testrunner.py src/py/tests/unit/build/test_typecheck.py src/py/tests/unit/build/test_js_test_runner.py && uv run --no-sync mypy src/py/vertebra/build/typecheck.py src/py/vertebra/build/testrunner.py src/py/tests/unit/build/test_typecheck.py src/py/tests/unit/build/test_js_test_runner.py && uv run --no-sync pytest src/py/tests/unit/build/test_typecheck.py src/py/tests/unit/build/test_js_test_runner.py -q --tb=short
```

## Acceptance Criteria

- [ ] `run_typecheck` and `_run_subprocess_runner` pass `build_node_path_env(frontend_root)` to subprocesses.
- [ ] Existing caller `NODE_PATH` entries are preserved after `<frontend_root>/node_modules`.
- [ ] `test_typecheck.py` and `test_js_test_runner.py` pass with zero Ruff/Mypy errors.
