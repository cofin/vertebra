---
type: Task
id: "ch11-tests-core:t03"
chapter_id: ch11-tests-core
title: "Delete runtime existence, stubtest-covered, and duplicate-lint tests"
description: "Delete callable and exists-only tests in server, ffi, and cli files, the four native exports-class tests, and the repo-wide check_extras rerun."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/test_freethreaded_gil.py
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/ffi/test_ffi.py
  - src/py/tests/unit/cli/test_cli_theme.py
  - src/py/tests/unit/build/test_packaging_and_pgo.py
  - .github/workflows/ci.yml
files:
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/test_freethreaded_gil.py
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/ffi/test_ffi.py
  - src/py/tests/unit/cli/test_cli_theme.py
  - src/py/tests/unit/build/test_packaging_and_pgo.py
tests:
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/test_freethreaded_gil.py
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/ffi/test_ffi.py
  - src/py/tests/unit/cli/test_cli_theme.py
  - src/py/tests/unit/build/test_packaging_and_pgo.py
estimated_loc: 160
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T08:15:41Z"
last_verified_commit: 38f17337
last_reviewed_commit: 5883c08c
verification_evidence: "Fast Chapter Gate green (ruff, strict mypy 442/442 files, 15,999 collected, 374 passed, review_setup validate)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T08:29:44Z"
commit: 38f17337
sources:
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
  - id: ci
    resource: .github/workflows/ci.yml
    title: "CI lint, mypy, and pytest jobs"
tags:
  - tests
  - tombstones
  - server
---

# Delete runtime existence, stubtest-covered, and duplicate-lint tests

## Objective & Scope Boundary

Delete tests whose only assertion is that a name exists, is callable, or returns a `bool`, plus native "exports class" tests that `mypy.stubtest` already covers. Delete the pytest rerun of `check_extras.py`, which CI already runs as its own step [^scout-tests-other] [^ci].

Class: `equivalent`. Chapter 1 runs first and rewrites parts of `test_runner.py`; skip any test it already removed.

## Bounded Read Manifest

- `server/test_hotpath_dispatch_and_freethreaded.py::test_subdomain_consolidation_and_shims`
- `test_freethreaded_gil.py::test_postgres_native_module_exports_classes`, `::test_oracle_native_module_exports_classes`, `::test_redis_native_module_exports_classes`, `::test_valkey_native_module_exports_classes`, `::test_native_modules_declare_gil_used_false`
- `server/test_runner.py::test_run_worker_exists_and_is_callable`, `::test_is_free_threaded_returns_bool`, `::test_run_worker_accepts_mounts_parameter`
- `ffi/test_ffi.py::test_submit_response_exists`
- `cli/test_cli_theme.py::test_module_console_singleton_exists`, `::test_status_context_manager_exists`
- `build/test_packaging_and_pgo.py::test_check_extras_bidirectional_parity_on_repo`
- `.github/workflows/ci.yml` step running `tools/scripts/check_extras.py`

## Contracts & Edge Cases

- `test_subdomain_consolidation_and_shims`: delete the `is not None` and `callable` lines. Keep the `ValibotGenerator` and `ZodGenerator` emit asserts only if no test under `unit/codegen` asserts `emit_schema` output for an object schema; otherwise delete the whole test.
- Delete the four `test_*_native_module_exports_classes` tests and their `_POSTGRES_CLASSES`-style tuples when nothing else uses them. Keep `test_native_modules_declare_gil_used_false` and every multi-thread test in `test_freethreaded_gil.py`.
- `vertebra._oracle.ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED is False` is a value, not an export. Move that one assert into `test_native_modules_declare_gil_used_false` behind `if mod_name == "vertebra._oracle"` only if no Oracle test asserts it; check with `git grep -n ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED -- src/py/tests`.
- `test_submit_response_exists` has no assert. Delete it; `test_non_blocking_dispatch` covers `submit_response`.
- `test_status_context_manager_exists` has no assert. Delete it; `test_status_non_tty_prints_message` covers `status()`.
- Keep `test_check_extras_*` tests that build a `tmp_path` repo; they test the checker itself.

## Test Matrix

| File | Expectation after cut |
| --- | --- |
| each file in `tests:` | passes; collected count drops by the deleted tests only |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/test_freethreaded_gil.py src/py/tests/unit/server/test_runner.py src/py/tests/unit/ffi/test_ffi.py src/py/tests/unit/cli/test_cli_theme.py src/py/tests/unit/build/test_packaging_and_pgo.py && uv run --no-sync ruff format --check src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/test_freethreaded_gil.py src/py/tests/unit/server/test_runner.py src/py/tests/unit/ffi/test_ffi.py src/py/tests/unit/cli/test_cli_theme.py src/py/tests/unit/build/test_packaging_and_pgo.py
uv run --no-sync mypy src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/test_freethreaded_gil.py src/py/tests/unit/server/test_runner.py src/py/tests/unit/ffi/test_ffi.py src/py/tests/unit/cli/test_cli_theme.py src/py/tests/unit/build/test_packaging_and_pgo.py
uv run --no-sync pytest src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/test_freethreaded_gil.py src/py/tests/unit/server/test_runner.py src/py/tests/unit/ffi/test_ffi.py src/py/tests/unit/cli/test_cli_theme.py src/py/tests/unit/build/test_packaging_and_pgo.py -q --tb=short
```

## Acceptance Criteria

- `git grep -n -e "_exists(" -e "exports_classes" -e "check_extras_bidirectional_parity_on_repo" -- src/py/tests/unit` returns no deleted test.
- `.github/workflows/ci.yml` still runs `tools/scripts/check_extras.py`.

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^ci]: `.github/workflows/ci.yml` — CI lint, mypy, and pytest jobs.
