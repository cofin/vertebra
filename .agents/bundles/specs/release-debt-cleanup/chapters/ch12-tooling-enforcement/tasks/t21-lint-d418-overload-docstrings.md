---
type: Task
id: "ch12-tooling-enforcement:t21"
chapter_id: ch12-tooling-enforcement
title: "Replace the overload docstring scanner with D418"
description: "Enable ruff D418 for .py files and narrow scan_public_docstrings --check-overloads to .pyi stubs (which ruff D418 intentionally skips)."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch12-tooling-enforcement:t08"
  - "ch12-tooling-enforcement:t12"
  - "ch12-tooling-enforcement:t20"
read_set:
  - "pyproject.toml"
  - "tools/docs/scan_public_docstrings.py"
  - "src/py/tests/unit/tools/test_public_docstrings.py"
  - "Makefile"
  - ".github/workflows/ci.yml"
  - ".github/workflows/docs.yml"
files:
  - "pyproject.toml"
  - "tools/docs/scan_public_docstrings.py"
  - "src/py/tests/unit/tools/test_public_docstrings.py"
  - "Makefile"
  - ".github/workflows/ci.yml"
  - ".github/workflows/docs.yml"
tests:
  - "src/py/tests/unit/tools/test_public_docstrings.py"
estimated_loc: 90
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: e374dee7
last_reviewed_commit: null
verification_evidence: "Temp proof: ruff D418 catches .py overloads and skips .pyi stubs; enabled D418 for .py and narrowed scanner to .pyi; 5 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: e374dee7
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: pyproject
    resource: pyproject.toml
    title: "Ruff, Mypy, and Pyright configuration"
  - id: docstrings
    resource: tools/docs/scan_public_docstrings.py
    title: "Public docstring scanners"
  - id: docstrings-test
    resource: src/py/tests/unit/tools/test_public_docstrings.py
    title: "Docstring scanner tests"
  - id: makefile
    resource: Makefile
    title: "Lint, test, docs, and wheel-check targets"
  - id: ci
    resource: .github/workflows/ci.yml
    title: "CI workflow lint, docs, and macOS Rust jobs"
  - id: docs-yml
    resource: .github/workflows/docs.yml
    title: "Docs publishing workflow"
tags:
  - lint
  - ruff
  - docs
---

# Replace the overload docstring scanner with D418

## Objective & Scope Boundary

`scan_public_docstrings --check-overloads` duplicates ruff `D418` on `.py` files, while Ruff `0.17.6` `D418` intentionally skips `.pyi` stub files [^scout] [^docstrings]. This task enables `D418` repo-wide for `.py` files and narrows `--check-overloads` to `.pyi` stubs only. The leak and TypedDict/Struct scanners stay; no linter covers them.

## Bounded Read Manifest

- `scan_public_docstrings.py::OverloadDocstringViolation`, `scan_overload_docstrings`, `_is_overload_decorated`, `_scan_module_overloads`, and the `--check-overloads` handling in `main` [^docstrings]
- `test_public_docstrings.py::test_scan_overload_docstrings_flags_documented_overloads_in_py_and_pyi` and `test_vertebra_public_docstrings_have_zero_leaks_and_zero_overload_docs` [^docstrings-test]
- `--check-overloads` in `Makefile` `docs`, `ci.yml` docs job, and `docs.yml` [^makefile] [^ci] [^docs-yml]

## Contracts & Edge Cases

- Add `"D418"` to `select`. No other `D` rule is enabled.
- Proof: Write a temporary file in a temporary directory outside the repository that contains one representative violation. Run the narrowed rule on it, confirm it fails, then delete the file. Record the command and output in `verification_evidence` before deleting any scanner. Use an `@overload` stub with a docstring in both a `.py` and a `.pyi` temp file.
- Narrow `scan_overload_docstrings` to `.pyi` stub files only (skipping `.py` files now covered by `D418`), keeping `--check-overloads` wired into `Makefile` `docs`, `ci.yml`, and `docs.yml`.
- Update `test_public_docstrings.py` to assert `.py` overloads are skipped by the scanner while `.pyi` overloads are flagged.
- Fix residual `D418` hits.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Documented overload in `.py` | Temp file | `D418` error |
| Documented overload in `.pyi` | Temp file | `scan_overload_docstrings` violation (`D418` skips `.pyi`) |
| Leak scanner | `test_public_docstrings.py` | Pass |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra src/py/tests tools docs/examples && uv run --no-sync pytest src/py/tests/unit/tools/test_public_docstrings.py -q --tb=short && uv run --no-sync python -m tools.docs.scan_public_docstrings --check-overloads src/py/vertebra
```

## Acceptance Criteria

- `D418` passes repo-wide on `.py` files and its proof is recorded.
- `scan_overload_docstrings --check-overloads` scans `.pyi` stub files only and passes on `src/py/vertebra`.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^pyproject]: `pyproject.toml` — Ruff, Mypy, and Pyright configuration.
[^docstrings]: `tools/docs/scan_public_docstrings.py` — Public docstring scanners.
[^docstrings-test]: `src/py/tests/unit/tools/test_public_docstrings.py` — Docstring scanner tests.
[^makefile]: `Makefile` — Lint, test, docs, and wheel-check targets.
[^ci]: `.github/workflows/ci.yml` — CI workflow lint, docs, and macOS Rust jobs.
[^docs-yml]: `.github/workflows/docs.yml` — Docs publishing workflow.
