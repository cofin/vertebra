---
type: Task
id: "ch11-tests-core:t20"
chapter_id: ch11-tests-core
title: "Relocate top-level unit test files into package directories"
description: "Move test_utils_* into unit/utils and unit/wasm, and move benchmark and review-setup tests into unit/tools with their CI and pre-commit references."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch11-tests-core:t06"
  - "ch11-tests-core:t15"
  - "ch11-tests-core:t17"
read_set:
  - src/py/tests/unit/test_utils_misc.py
  - src/py/tests/unit/test_utils_init.py
  - src/py/tests/unit/test_utils_json.py
  - src/py/tests/unit/test_bench_infrastructure.py
  - src/py/tests/unit/test_benchmarks_cli.py
  - src/py/tests/unit/test_review_setup.py
  - .pre-commit-config.yaml
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
files:
  - src/py/tests/unit/test_utils_misc.py
  - src/py/tests/unit/test_utils_init.py
  - src/py/tests/unit/test_utils_json.py
  - src/py/tests/unit/utils/test_init.py
  - src/py/tests/unit/utils/test_config_tools.py
  - src/py/tests/unit/utils/test_module_loader.py
  - src/py/tests/unit/utils/test_serializers.py
  - src/py/tests/unit/wasm/__init__.py
  - src/py/tests/unit/wasm/test_wasm.py
  - src/py/tests/unit/test_bench_infrastructure.py
  - src/py/tests/unit/test_benchmarks_cli.py
  - src/py/tests/unit/test_review_setup.py
  - src/py/tests/unit/tools/test_bench_infrastructure.py
  - src/py/tests/unit/tools/test_benchmarks_cli.py
  - src/py/tests/unit/tools/test_review_setup.py
  - .pre-commit-config.yaml
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
tests:
  - src/py/tests/unit/utils/
  - src/py/tests/unit/wasm/
  - src/py/tests/unit/tools/test_bench_infrastructure.py
  - src/py/tests/unit/tools/test_benchmarks_cli.py
  - src/py/tests/unit/tools/test_review_setup.py
estimated_loc: 2400
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
  - id: pre-commit
    resource: .pre-commit-config.yaml
    title: "Pre-commit review-setup hook file filter"
  - id: bench-chapter
    resource: .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
    title: "Benchmark testing chapter citing bench infrastructure tests"
tags:
  - tests
  - layout
  - tools
---

# Relocate top-level unit test files into package directories

## Objective & Scope Boundary

Move the top-level `unit/test_utils_*.py`, `test_bench_infrastructure.py`, `test_benchmarks_cli.py`, and `test_review_setup.py` into the directories of the packages they test [^scout-tests-other]. Update the pre-commit hook filter that names `test_review_setup.py` [^pre-commit].

Class: `equivalent` (pure move).

## Bounded Read Manifest

- Each top-level file in `files:`
- `.pre-commit-config.yaml` `review-setup` hook `files:` regex
- `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md`

## Contracts & Edge Cases

- Every move is byte-for-byte for test bodies, fixtures, and helpers. Only imports, the module docstring, and repo-root path depth change.
- Every new test directory gets an empty `__init__.py`, because `unit/` uses package-mode collection and file basenames repeat across directories.
- Recompute every `Path(__file__).resolve().parents[N]` for the new depth. Prefer one module constant `_REPO_ROOT` per file.
- A private helper used by tests in two target files moves to a `_<topic>_doubles.py` module beside them. No helper is copied.
- Before deleting the old file, run `git grep -n -F "<old path>"` and `git grep -n -F "<old basename>"`. Update every hit in `.agents/bundles/**`, `.agents/skills/**`, `docs/**`, `Makefile`, `.github/workflows/**`, and `.pre-commit-config.yaml` in this task, including OKF `sources:` resources and `[^id]:` footnotes.
- Count tests before and after with `uv run --no-sync pytest <old and new paths> --collect-only -q | tail -1`. The totals match.
| Current | Target |
| --- | --- |
| `test_utils_init.py` | `utils/test_init.py` |
| `test_utils_misc.py` | split by module: `utils/test_config_tools.py`, `utils/test_module_loader.py`, and the `type_guards` test appended to the existing utils file that tests `type_guards`, or `utils/test_type_guards.py` |
| `test_utils_json.py`, serializer tests | `utils/test_serializers.py` |
| `test_utils_json.py`, `wasm_*` tests | `wasm/test_wasm.py` |
| `test_utils_json.py`, `test_zero_copy_grpc_lpm_framing_and_codec_registry` | the test file of the module it imports (`utils/test_serializers.py` when it imports serializer names) |
| `test_bench_infrastructure.py`, `test_benchmarks_cli.py`, `test_review_setup.py` | `tools/` with the same basename |

- `test_bench_infrastructure.py` defines `_REPO_ROOT = Path(__file__).resolve().parents[4]`; it becomes `parents[5]`.
- `test_review_setup.py` uses `Path.cwd()`; no change.
- In `.pre-commit-config.yaml`, change `src/py/tests/unit/test_review_setup\.py` to `src/py/tests/unit/tools/test_review_setup\.py`.
- If chapter 1 deleted some `vertebra.utils` modules, drop their target files from the table.
- `wasm/test_wasm.py` exists from `t15`; append to it.

## Test Matrix

| Check | Expectation |
| --- | --- |
| collected count under `unit/` before and after | equal |
| `pre-commit run review-setup --all-files` | passes |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit && uv run --no-sync ruff format --check src/py/tests/unit
uv run --no-sync mypy src/py/tests/unit/utils src/py/tests/unit/wasm src/py/tests/unit/tools/test_bench_infrastructure.py src/py/tests/unit/tools/test_benchmarks_cli.py src/py/tests/unit/tools/test_review_setup.py
uv run --no-sync pytest src/py/tests/unit/utils src/py/tests/unit/wasm src/py/tests/unit/tools/test_bench_infrastructure.py src/py/tests/unit/tools/test_benchmarks_cli.py src/py/tests/unit/tools/test_review_setup.py -n auto -q --tb=short
uv run --no-sync python -m tools.scripts.review_setup validate
```

## Acceptance Criteria

- `ls src/py/tests/unit/test_*.py` lists only `test_conftest_shm_cleanup.py`, `test_freethreaded_gil.py`, `test_import_boundaries.py`, and `test_typing.py`.
- `git grep -n -e "unit/test_utils_" -e "unit/test_bench_infrastructure" -e "unit/test_review_setup" -e "unit/test_benchmarks_cli"` returns nothing.

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^pre-commit]: `.pre-commit-config.yaml` — Pre-commit review-setup hook file filter.
[^bench-chapter]: `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` — Benchmark testing chapter citing bench infrastructure tests.
