---
type: Task
id: "ch12-tooling-enforcement:t20"
chapter_id: ch12-tooling-enforcement
title: "Replace import-ban scanners with ruff TID251"
description: "Ban vertebra._typing, importlib.import_module, and msgspec.json.schema_components through ruff banned-api and delete the review_setup and test scanners it replaces."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: static_validation
depends_on: []
read_set:
  - "pyproject.toml"
  - "tools/scripts/review_setup/validator.py::ReviewSetupValidator._check_python_imports"
  - "src/py/tests/unit/test_import_boundaries.py"
  - "src/py/tests/unit/tools/test_review_setup.py"
files:
  - "pyproject.toml"
  - "tools/scripts/review_setup/validator.py"
  - "src/py/tests/unit/tools/test_review_setup.py"
  - "src/py/tests/unit/test_import_boundaries.py"
tests:
  - "src/py/tests/unit/tools/test_review_setup.py"
  - "src/py/tests/unit/test_import_boundaries.py"
estimated_loc: 160
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: 532ff92b
last_reviewed_commit: null
verification_evidence: "Baseline 93 hits (0 non-owner prod); temp proof rejected all 3 banned APIs + relative ._typing; 40 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: 532ff92b
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: scout-tests
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: source-scanner inventory"
  - id: pyproject
    resource: pyproject.toml
    title: "Ruff, Mypy, and Pyright configuration"
  - id: review-setup
    resource: tools/scripts/review_setup/validator.py
    title: "Agentic review setup validator"
  - id: ch11-handoff
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch11-tests-core/spec.md
    title: "Scanner hand-off table and post-ch11 test layout"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec, requirements, acceptance line, and Cross-Chapter Ordering"
tags:
  - lint
  - ruff
  - enforcement
---

# Replace import-ban scanners with ruff TID251

## Objective & Scope Boundary

`review_setup._check_python_imports` and one unit-test scanner re-implement import bans that ruff `TID251` provides [^scout] [^scout-tests]. This task moves the bans into `pyproject.toml` and deletes those checks. The rule covers no more code than the checks it replaces: tests and tools are exempt, as the root acceptance line allows [^root-spec]. Import-boundary gates in `unit/test_import_boundaries.py` are permanent and stay [^ch11-handoff].

Test paths are the ones chapter 11 leaves: `review_setup` tests live in `src/py/tests/unit/tools/test_review_setup.py`, and the scanners live in `src/py/tests/unit/test_import_boundaries.py` [^ch11-handoff].

## Bounded Read Manifest

- `pyproject.toml` `[tool.ruff.lint]` [^pyproject]
- `review_setup.py::ReviewSetupValidator._check_python_imports` and its allowlists `allowed_private_typing` and `allowed_import_module` [^review-setup]
- `src/py/tests/unit/tools/test_review_setup.py::test_python_imports_catches_private_typing_and_raw_import_module`
- `src/py/tests/unit/test_import_boundaries.py::test_scanned_modules_do_not_call_msgspec_schema_components` and the `_SCANNED_SUBTREES` and `_iter_scanned_python_files` helpers

## Contracts & Edge Cases

- Baseline on the planning tree, with the three bans and no ignores: 105 `TID251` hits. 92 are in `src/py/tests` (reloads such as `shm_test_support.py` and `test_sqlspec_driver_dispatch.py`, and the `vertebra._typing` imports in the typing test), 1 is in `tools/docs/generate_cli_docs.py`, and 12 are in the four owner files under `src/py/vertebra`. No other production file hits. Rerun the count before editing and record it in `verification_evidence`.
- Add `"TID251"` to `select`. Add `[tool.ruff.lint.flake8-tidy-imports.banned-api]` entries: `"vertebra._typing"` (msg: import from `vertebra.typing`), `"importlib.import_module"` (msg: use `vertebra.utils.module_loader`), `"msgspec.json.schema_components"` (msg: use `vertebra.utils.serializers.schema_components`).
- `[tool.ruff.lint.per-file-ignores]` grants `TID251` to:
  - The owner files: `src/py/vertebra/typing.py`, `src/py/vertebra/utils/module_loader.py`, `src/py/vertebra/build/packaging/_onefile_extract.py`, and `src/py/vertebra/utils/serializers/_schema.py`.
  - `"src/py/tests/**"` and `"tools/**"`. The `importlib.import_module` and `schema_components` checks never covered tests or tools, so the rule stays no wider than the checks it replaces.
- The tests-wide exemption also lifts the `vertebra._typing` ban in tests, which `review_setup` enforces today. The only test that imports `vertebra._typing` is `src/py/tests/unit/test_typing.py`, which the current allowlist already exempts, so no enforced case is lost. Record this in `verification_evidence`.
- `docs/examples` stays under the rule with zero baseline hits; examples teach the public import paths.
- Proof: write a temporary file in a temporary directory outside the repository that contains one representative violation. Run the narrowed rule on it, confirm it fails, then delete the file. Record the command and output in `verification_evidence` before deleting any check. Prove each banned name, including a relative `from ._typing import X` inside `src/py/vertebra/` and attribute access `msgspec.json.schema_components(...)`. If ruff does not resolve the relative form, keep that one sub-check in `review_setup.py` and record why.
- `_check_python_imports` keeps only the PY-07 naming checks (`Vertebra*`, `Native*`, `*Vtb*` classes and top-level aliases) and the storage-plane `to_thread` check. Ruff has no per-path banned-api, so `to_thread` stays custom. Delete `allowed_private_typing` and `allowed_import_module`. The rule key `python_imports` stays.
- `test_python_imports_catches_private_typing_and_raw_import_module` keeps its naming assertions and drops the import assertions; rename it `test_python_imports_catches_naming_violations`.
- In `unit/test_import_boundaries.py`, delete `test_scanned_modules_do_not_call_msgspec_schema_components`. Keep `_SCANNED_SUBTREES` and `_iter_scanned_python_files` while `test_scanned_modules_have_no_function_scoped_imports` uses them; `t23` removes them.
- Keep every permanent import-boundary gate in that file: `test_framework_extension_imports_isolated_from_siblings_and_alchemy`, `test_framework_extensions_do_not_import_each_other`, `test_db_adapters_do_not_import_agent`, `test_google_embedder_does_not_import_storage`, and `test_valkey_queue_backend_does_not_import_redis`. `TID251` has no per-path scope and cannot express them.
- Fix residual `TID251` hits in `src/py/vertebra` and `docs/examples` only. Expected count after the ignores: zero.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Banned import in temp file | `from vertebra._typing import X` | `TID251` error |
| Banned call in temp file | `importlib.import_module("x")` | `TID251` error |
| Banned attribute in temp file | `msgspec.json.schema_components(...)` | `TID251` error |
| Owner file | `vertebra/utils/module_loader.py` | No error |
| Test reload | `src/py/tests/unit/shm_test_support.py` | No error |
| Naming rule | Fixture class `NativeFoo` | `review_setup` still reports it |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra src/py/tests tools docs/examples && uv run --no-sync pytest src/py/tests/unit/tools/test_review_setup.py src/py/tests/unit/test_import_boundaries.py -q --tb=short && make review-check
```

## Acceptance Criteria

- `TID251` is enabled with three banned names and passes repo-wide, with ignores only for the four owner files, `src/py/tests/**`, and `tools/**`.
- Proof output is recorded for each banned name.
- `test_scanned_modules_do_not_call_msgspec_schema_components` and the import sub-checks in `review_setup.py` are gone; the naming and `to_thread` checks and the five import-boundary gates remain.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^scout-tests]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: source-scanner inventory.
[^pyproject]: `pyproject.toml` — Ruff, Mypy, and Pyright configuration.
[^review-setup]: `tools/scripts/review_setup/validator.py` — Agentic review setup validator.
[^ch11-handoff]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch11-tests-core/spec.md` — Scanner hand-off table and post-ch11 test layout.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec, requirements, acceptance line, and Cross-Chapter Ordering.
