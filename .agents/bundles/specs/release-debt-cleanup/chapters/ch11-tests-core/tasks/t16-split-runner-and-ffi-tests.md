---
type: Task
id: "ch11-tests-core:t16"
chapter_id: ch11-tests-core
title: "Split server runner tests and redistribute ffi tests"
description: "Move test_runner.py into test_dispatch.py and test_worker.py, and move worker and handler-id tests out of ffi/test_ffi.py."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch11-tests-core:t09"
  - "ch11-tests-core:t14"
read_set:
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/ffi/test_ffi.py
  - src/py/tests/unit/server/test_routing.py
  - src/py/vertebra/server/
  - .agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md
  - .agents/bundles/knowledge/workflow.md
files:
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/server/test_dispatch.py
  - src/py/tests/unit/server/test_worker.py
  - src/py/tests/unit/server/test_routing.py
  - src/py/tests/unit/ffi/test_ffi.py
  - .agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md
  - .agents/bundles/knowledge/workflow.md
tests:
  - src/py/tests/unit/server/test_dispatch.py
  - src/py/tests/unit/server/test_worker.py
  - src/py/tests/unit/server/test_routing.py
  - src/py/tests/unit/ffi/test_ffi.py
estimated_loc: 2800
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T08:15:41Z"
last_verified_commit: b9a82a5f
last_reviewed_commit: 5883c08c
verification_evidence: "Fast Chapter Gate green (ruff, strict mypy 442/442 files, 15,999 collected, 374 passed, review_setup validate)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T08:29:44Z"
commit: b9a82a5f
sources:
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
  - id: workflow
    resource: .agents/bundles/knowledge/workflow.md
    title: "Project workflow chapter that cites test_runner.py"
tags:
  - tests
  - layout
  - server
---

# Split server runner tests and redistribute ffi tests

## Objective & Scope Boundary

Split `unit/server/test_runner.py` (2,500 lines) into `test_dispatch.py` and `test_worker.py`. Move the worker and handler-id tests out of `unit/ffi/test_ffi.py`, which keeps only `vertebra._vertebra` binding tests [^scout-tests-other].

Class: `equivalent` (pure move).

## Bounded Read Manifest

- `src/py/tests/unit/server/test_runner.py` and `src/py/tests/unit/ffi/test_ffi.py`
- `ls src/py/vertebra/server/` after chapter 1, which splits `_dispatch.py`
- References in `gotchas/pyo3-and-python-runtime.md` and `workflow.md`

## Contracts & Edge Cases

- Every move is byte-for-byte for test bodies, fixtures, and helpers. Only imports, the module docstring, and repo-root path depth change.
- Every new test directory gets an empty `__init__.py`, because `unit/` uses package-mode collection and file basenames repeat across directories.
- Recompute every `Path(__file__).resolve().parents[N]` for the new depth. Prefer one module constant `_REPO_ROOT` per file.
- A private helper used by tests in two target files moves to a `_<topic>_doubles.py` module beside them. No helper is copied.
- Before deleting the old file, run `git grep -n -F "<old path>"` and `git grep -n -F "<old basename>"`. Update every hit in `.agents/bundles/**`, `.agents/skills/**`, `docs/**`, `Makefile`, `.github/workflows/**`, and `.pre-commit-config.yaml` in this task, including OKF `sources:` resources and `[^id]:` footnotes.
- Count tests before and after with `uv run --no-sync pytest <old and new paths> --collect-only -q | tail -1`. The totals match.
- Tests of `vertebra.server._dispatch*` names (`partition_batch`, `dispatch_*`, `resolve_*`, `call_*`, `sync_*`, `async_*`, `request_*`) -> `test_dispatch.py`. If chapter 1 split `_dispatch.py` into several modules and `test_dispatch.py` passes 1,200 lines, split by those modules instead.
- Tests of `vertebra.server.worker` (`worker_*`, `run_worker`, `event_*`, `asgi_*` worker loop) -> `test_worker.py`. A remaining `zpages` test goes to `unit/server/test_platform.py`, which `t14` created.
- From `test_ffi.py`: `test_worker_import_app_*`, `test_worker_main_*`, `test_worker_module_executes_main_when_run_as_script` -> `test_worker.py`; `test_handler_id_cross_language*` -> `test_routing.py`.
- `test_runner.py` no longer exists at the end.

## Test Matrix

| Check | Expectation |
| --- | --- |
| collected test count, old vs new files | equal |
| new and edited files | pass |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/server src/py/tests/unit/ffi && uv run --no-sync ruff format --check src/py/tests/unit/server src/py/tests/unit/ffi
uv run --no-sync mypy src/py/tests/unit/server/test_dispatch.py src/py/tests/unit/server/test_worker.py src/py/tests/unit/server/test_routing.py src/py/tests/unit/ffi/test_ffi.py
uv run --no-sync pytest src/py/tests/unit/server/test_dispatch.py src/py/tests/unit/server/test_worker.py src/py/tests/unit/server/test_routing.py src/py/tests/unit/ffi/test_ffi.py -n auto -q --tb=short
uv run --no-sync python -m tools.scripts.review_setup validate
```

## Acceptance Criteria

- `git grep -n "server/test_runner"` returns nothing.
- `test_ffi.py` imports nothing from `vertebra.server.worker`.

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^workflow]: `.agents/bundles/knowledge/workflow.md` — Project workflow chapter that cites test_runner.py.
