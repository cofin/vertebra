---
type: Task
id: "ch12-tooling-enforcement:t29"
chapter_id: ch12-tooling-enforcement
title: "Enable Pyright unnecessary-check and unused rules"
description: "Turn on reportUnnecessaryIsInstance, Comparison, Cast, Contains, reportUnusedClass, and reportUnusedFunction as errors, add tools to pyright include, drop the positional path from Makefile pyright invocations, and fix residual hits."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch12-tooling-enforcement:t18"
  - "ch12-tooling-enforcement:t28"
read_set:
  - "pyproject.toml"
  - "Makefile"
  - "src/py/tests/unit/test_typing.py::test_pyproject_typing_and_coverage_policy"
files:
  - "pyproject.toml"
  - "Makefile"
  - "src/py/tests/unit/test_typing.py"
  - "src/py/vertebra/**/*.py"
  - "tools/**/*.py"
  - "CHANGELOG.md"
tests:
  - "src/py/tests/unit/test_typing.py"
estimated_loc: 350
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: dca3a506
last_reviewed_commit: null
verification_evidence: "Baseline 251 errors -> 0 errors across vertebra+tools; temp proof fired reportUnnecessaryIsInstance; bare pyright in Makefile; 1,687 mirrored tests passed; micro-bench neutral"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: dca3a506
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: pyproject
    resource: pyproject.toml
    title: "Ruff, Mypy, and Pyright configuration"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec, requirements, and Owner Approval Register"
  - id: test-typing
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch11-tests-core/tasks/t22-delete-config-pins-and-style-scanners.md
    title: "PA-26 task that deletes test_pyproject_typing_and_coverage_policy from unit/test_typing.py"
tags:
  - lint
  - pyright
  - enforcement
---

# Enable Pyright unnecessary-check and unused rules

## Objective & Scope Boundary

With these rules on, pyright reported 320 errors before cleanup, 250 of them `reportUnnecessaryIsInstance` [^scout]. They are the native detector for R1 over-checks [^root-spec]. This task implements the approved Pyright part of PA-28.

## Bounded Read Manifest

- `pyproject.toml` `[tool.pyright]` [^pyproject]
- `Makefile` `pyright` invocations in `lint`, `lint-py`, and `lint-all` (note `ci.yml` delegates `lint-python` to `make lint-py` via `t18`)
- `src/py/tests/unit/test_typing.py::test_pyproject_typing_and_coverage_policy`, if still present after `ch11-tests-core:t22` [^test-typing]
- `uv run --no-sync pyright` output with the new settings
- Dead-code candidates from the scout: `db/arrow.py`, `db/adapters/{valkey,redis}/core.py`, `db/adapters/postgres/change_stream.py`, `framework/_router.py`, `extensions/sqlspec/_driver.py`, `extensions/sqlspec/adapters/spanner/adk.py`, `extensions/flask/{sessions,json_provider}.py`, `extensions/fastapi/responses.py` [^scout]

## Contracts & Edge Cases

- Set `reportUnnecessaryIsInstance`, `reportUnnecessaryComparison`, `reportUnnecessaryCast`, `reportUnnecessaryContains`, `reportUnusedClass`, `reportUnusedFunction` to `"error"`. Set `include = ["src/py/vertebra", "tools"]`.
- Update `Makefile` (`lint`, `lint-py`, `lint-all`) from `uv run --no-sync pyright src/py/vertebra` to `uv run --no-sync pyright` (no positional path) so `[tool.pyright] include = ["src/py/vertebra", "tools"]` executes in local lint targets and CI (`make lint-py` from `t18`). If `.github/workflows/ci.yml` still has any direct `pyright src/py/vertebra` invocation, remove its positional path too.
- `reportUnnecessary*` hits: delete the check. If the value comes from an untrusted boundary, widen the annotation to what arrives instead.
- `reportUnused*` hits: prove each with `git grep -n -F <name>` plus `__all__`, config, docs, and dynamic-dispatch checks before deleting. Symbols named in docs or knowledge chapters are public; stop and report a new register row.
- Delete `test_pyproject_typing_and_coverage_policy` if `ch11` left it (config pin, R7).
- Hot path: `db/adapters/postgres/types.py` and any per-request module. Run `make bench-micro` before and after; regressions follow the root edge-case rule.
- Add one `CHANGELOG.md` entry under the unreleased heading for this change, in the same commit.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Pyright | `uv run --no-sync pyright` and `make -n lint-py \| grep -F "pyright"` | Exit 0; no positional `src/py/vertebra` argument |
| Temp file proof | `x: int = 1; isinstance(x, int)` | `reportUnnecessaryIsInstance` error |
| Hot path | `make bench-micro` before and after | Within `bench-check` threshold |

## Verification

```bash
uv run --no-sync pyright && uv run --no-sync pytest src/py/tests/unit/test_typing.py <mirrored test files for touched modules> -q --tb=short
```

## Acceptance Criteria

- Pyright passes on `src/py/vertebra` and `tools` with the six rules as errors, and `Makefile` runs bare `uv run --no-sync pyright` with no positional path override.
- Each deleted unused symbol has grep proof in evidence.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^pyproject]: `pyproject.toml` — Ruff, Mypy, and Pyright configuration.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec, requirements, and Owner Approval Register.
[^test-typing]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch11-tests-core/tasks/t22-delete-config-pins-and-style-scanners.md` — PA-26 task that deletes test_pyproject_typing_and_coverage_policy from unit/test_typing.py.
