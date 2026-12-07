---
type: Task
id: "ch11-tests-core:t17"
chapter_id: ch11-tests-core
title: "Split the packaging and PGO catch-all test file"
description: "Move test_packaging_and_pgo.py into build/packaging files and tools test files that mirror their modules, updating knowledge and active-spec references."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch11-tests-core:t03"
  - "ch11-tests-core:t05"
read_set:
  - src/py/tests/unit/build/test_packaging_and_pgo.py
  - src/py/vertebra/build/packaging/
  - tools/scripts/check_extras.py
  - .agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
  - .agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
  - .agents/bundles/specs/native-drivers-expansion/
files:
  - src/py/tests/unit/build/test_packaging_and_pgo.py
  - src/py/tests/unit/build/packaging/__init__.py
  - src/py/tests/unit/build/packaging/test_standalone.py
  - src/py/tests/unit/build/packaging/test_onefile.py
  - src/py/tests/unit/build/packaging/test_pgo.py
  - src/py/tests/unit/build/packaging/test_extension_wheels.py
  - src/py/tests/unit/tools/test_build_server_binary.py
  - src/py/tests/unit/tools/test_check_extras.py
  - .agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
  - .agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
  - .agents/bundles/specs/native-drivers-expansion/
tests:
  - src/py/tests/unit/build/packaging/
  - src/py/tests/unit/tools/test_build_server_binary.py
  - src/py/tests/unit/tools/test_check_extras.py
estimated_loc: 1900
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T08:15:41Z"
last_verified_commit: 47101101
last_reviewed_commit: 5883c08c
verification_evidence: "Fast Chapter Gate green (ruff, strict mypy 442/442 files, 15,999 collected, 374 passed, review_setup validate)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T08:29:44Z"
commit: 47101101
sources:
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
  - id: packaging-chapter
    resource: .agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md
    title: "Packaging and PGO domain chapter"
tags:
  - tests
  - layout
  - packaging
---

# Split the packaging and PGO catch-all test file

## Objective & Scope Boundary

Split `unit/build/test_packaging_and_pgo.py` (1,923 lines) into `unit/build/packaging/` files mirroring `vertebra.build.packaging`, plus `unit/tools/` files for tests of `tools/` scripts [^scout-tests-other].

Class: `equivalent` (pure move).

## Bounded Read Manifest

- `src/py/tests/unit/build/test_packaging_and_pgo.py`
- `ls src/py/vertebra/build/packaging/`
- `git grep -n test_packaging_and_pgo -- .agents docs` (knowledge chapters and the active `native-drivers-expansion` spec, which cites `test_optional_extension_pyproject_isolation_and_bundler_extra`)

## Contracts & Edge Cases

- Every move is byte-for-byte for test bodies, fixtures, and helpers. Only imports, the module docstring, and repo-root path depth change.
- Every new test directory gets an empty `__init__.py`, because `unit/` uses package-mode collection and file basenames repeat across directories.
- Recompute every `Path(__file__).resolve().parents[N]` for the new depth. Prefer one module constant `_REPO_ROOT` per file.
- A private helper used by tests in two target files moves to a `_<topic>_doubles.py` module beside them. No helper is copied.
- Before deleting the old file, run `git grep -n -F "<old path>"` and `git grep -n -F "<old basename>"`. Update every hit in `.agents/bundles/**`, `.agents/skills/**`, `docs/**`, `Makefile`, `.github/workflows/**`, and `.pre-commit-config.yaml` in this task, including OKF `sources:` resources and `[^id]:` footnotes.
- Count tests before and after with `uv run --no-sync pytest <old and new paths> --collect-only -q | tail -1`. The totals match.
- `standalone_*` tests -> `build/packaging/test_standalone.py`; `onefile_*`, `zstd_*`, `payload_*` -> `test_onefile.py`; PGO tests -> `test_pgo.py`.
- Optional-extension pyproject isolation, SQLAlchemy entry-point, and stub-exclusion tests (including `test_optional_extension_pyproject_isolation_and_bundler_extra`, `test_pyproject_sqlalchemy_dialect_entry_points_set_is_complete`, `test_pyproject_sqlalchemy_dialect_entry_points_resolve`) -> `test_extension_wheels.py`.
- Tests of `tools/scripts/build_server_binary*` or server binary probes -> `unit/tools/test_build_server_binary.py`.
- `check_extras` tests, `test_optional_dependency_literals_name_declared_extras`, `test_optional_dependency_gate_reports_each_malformed_literal`, and the `_optional_dependency_violations` helper chain -> `unit/tools/test_check_extras.py`.
- Config-pin tests (`test_release_workflow_python_315_matrix`, `test_build_rs_and_maturin_wheel_include_for_relocatable_server`, `test_makefile_and_ci_release_workflows_wire_core_wheel_smoke_and_arm64`) move with their subject unchanged; `t22` deletes them.
- Update the `native-drivers-expansion` spec and task references to the new path in the same commit, because `review_setup` checks bundle `sources:` paths.

## Test Matrix

| Check | Expectation |
| --- | --- |
| collected test count, old vs new files | equal |
| new files | pass |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/build src/py/tests/unit/tools && uv run --no-sync ruff format --check src/py/tests/unit/build src/py/tests/unit/tools
uv run --no-sync mypy src/py/tests/unit/build/packaging src/py/tests/unit/tools/test_build_server_binary.py src/py/tests/unit/tools/test_check_extras.py
uv run --no-sync pytest src/py/tests/unit/build/packaging src/py/tests/unit/tools/test_build_server_binary.py src/py/tests/unit/tools/test_check_extras.py -n auto -q --tb=short
uv run --no-sync python -m tools.scripts.review_setup validate
```

## Acceptance Criteria

- `git grep -n "test_packaging_and_pgo"` returns nothing.

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^packaging-chapter]: `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md` — Packaging and PGO domain chapter.
