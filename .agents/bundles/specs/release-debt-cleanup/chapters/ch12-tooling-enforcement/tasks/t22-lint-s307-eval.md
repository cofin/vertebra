---
type: Task
id: "ch12-tooling-enforcement:t22"
chapter_id: ch12-tooling-enforcement
title: "Replace the eval scanner with ruff S307"
description: "Enable ruff S307 with ignores for the DI hint-resolution owner and tests, and delete the zero-eval scanner in unit/test_import_boundaries.py."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: static_validation
depends_on:
  - "ch12-tooling-enforcement:t21"
read_set:
  - "pyproject.toml"
  - "src/py/tests/unit/test_import_boundaries.py"
  - "src/py/vertebra/framework/di/_core.py::_safe_get_type_hints"
  - "src/py/tests/unit/extensions/django/test_storage.py"
files:
  - "pyproject.toml"
  - "src/py/tests/unit/test_import_boundaries.py"
tests:
  - "src/py/tests/unit/test_import_boundaries.py"
  - "src/py/tests/unit/extensions/django/test_storage.py"
estimated_loc: 25
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: 0814a4b0
last_reviewed_commit: null
verification_evidence: "Baseline 3 hits; temp proof rejected eval(1) with S307; 94 passed; eval scanner deleted"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: 0814a4b0
sources:
  - id: scout-tests
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: source-scanner inventory"
  - id: pyproject
    resource: pyproject.toml
    title: "Ruff, Mypy, and Pyright configuration"
  - id: di-core
    resource: src/py/vertebra/framework/di/_core.py
    title: "DI hint resolution with the string-annotation eval fallback"
  - id: ch11-handoff
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch11-tests-core/spec.md
    title: "Scanner hand-off table and post-ch11 test layout"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec, acceptance line, and Cross-Chapter Ordering"
tags:
  - lint
  - ruff
  - enforcement
---

# Replace the eval scanner with ruff S307

## Objective & Scope Boundary

`src/py/tests/unit/test_import_boundaries.py::test_agent_schema_module_has_no_eval_calls` parses `agent/core/schema.py` to prove it never calls `eval` [^scout-tests] [^ch11-handoff]. Ruff `S307` checks every file. This task enables the rule, exempts the two legitimate `eval` sites, and deletes the scanner.

## Bounded Read Manifest

- `src/py/tests/unit/test_import_boundaries.py::test_agent_schema_module_has_no_eval_calls` [^ch11-handoff]
- `src/py/vertebra/framework/di/_core.py::_safe_get_type_hints` (the string-annotation `eval` fallback) [^di-core]
- `src/py/tests/unit/extensions/django/test_storage.py`: the two `MigrationWriter` round-trip tests that `eval` the serialized expression
- `pyproject.toml` `[tool.ruff.lint]` [^pyproject]

## Contracts & Edge Cases

- Baseline on the planning tree: `ruff check --select S307` reports three hits. One is `di/_core.py::_safe_get_type_hints`. Two are the Django storage migration round-trip tests (`test_django_storage_migration_writer_round_trips_configuration` and `test_django_storage_migration_writer_preserves_provider_options`), which chapter 10 moves to `extensions/django/test_storage.py`. Rerun the count before editing and record it in `verification_evidence`.
- Add `"S307"` to `select`.
- `[tool.ruff.lint.per-file-ignores]`:
  - `"src/py/vertebra/framework/di/_core.py" = ["S307"]`. `_safe_get_type_hints` evaluates string annotations of user-defined, function-local types against the caller's namespace. `ch02-framework:t04` keeps that fallback, and removing it would change DI resolution for users. Record this reason in `verification_evidence`.
  - `"src/py/tests/**" = ["S307"]`. The Django tests `eval` the expression `MigrationWriter.serialize` returns, which is what Django does when it loads a migration. A `repr` comparison would not exercise the round trip, so the tests keep `eval`. This is the test-wide exemption the root acceptance line allows [^root-spec].
- Proof: write a temporary file in a temporary directory outside the repository that contains one representative violation. Run the narrowed rule on it, confirm it fails, then delete the file. Record the command and output in `verification_evidence` before deleting the scanner. Use `eval("1")`.
- Delete `test_agent_schema_module_has_no_eval_calls`. `agent/core/schema.py` has no ignore, so `S307` covers it.
- Any residual `S307` hit outside the two ignores is fixed, or reported if the fix changes public behavior.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| `eval` in temp file | `eval("1")` | `S307` error |
| DI owner file | `framework/di/_core.py` | No error |
| Django migration round trip | `extensions/django/test_storage.py` | No error; tests pass |
| Boundary gates | `unit/test_import_boundaries.py` | Pass without the `eval` scanner |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra src/py/tests tools docs/examples && uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/extensions/django/test_storage.py -q --tb=short
```

## Acceptance Criteria

- `S307` passes repo-wide with ignores only for `framework/di/_core.py` and `src/py/tests/**`, and its proof is recorded.
- No test parses source to find `eval`.

[^scout-tests]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: source-scanner inventory.
[^pyproject]: `pyproject.toml` — Ruff, Mypy, and Pyright configuration.
[^di-core]: `src/py/vertebra/framework/di/_core.py` — DI hint resolution with the string-annotation eval fallback.
[^ch11-handoff]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch11-tests-core/spec.md` — Scanner hand-off table and post-ch11 test layout.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec, acceptance line, and Cross-Chapter Ordering.
