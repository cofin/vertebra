---
type: Task
id: "ch01-naming-sweep:t22"
chapter_id: ch01-naming-sweep
title: "Extend PY-07 validator rules in review_setup/validator.py and add unit tests"
description: "Extend ReviewSetupValidator._check_python_imports to reject public Shm*/SHM* classes, ZeroCopy* classes, *_vtb classes, AsyncAdapt_vertebra_* classes, py_* stub functions, and forbidden top-level aliases while allowlisting SHMAllocationPolicy and ZeroCopySendResponse."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch01-naming-sweep:t02"
  - "ch01-naming-sweep:t03"
  - "ch01-naming-sweep:t06"
  - "ch01-naming-sweep:t07"
  - "ch01-naming-sweep:t21"
read_set:
  - "tools/scripts/review_setup/validator.py:387-484"
  - "src/py/tests/unit/tools/test_review_setup.py:625-665"
  - "src/py/vertebra/server/platform.py:188-198"
  - "src/py/vertebra/server/_asgi/_wire.py:22-35"
files:
  - tools/scripts/review_setup/validator.py
tests:
  - src/py/tests/unit/tools/test_review_setup.py
estimated_loc: 110
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-validator
    resource: tools/scripts/review_setup/validator.py
    title: "PY-07 naming and bundle structural validator"
  - id: src-validator-test
    resource: src/py/tests/unit/tools/test_review_setup.py
    title: "Review setup validator unit test suite"
  - id: src-platform
    resource: src/py/vertebra/server/platform.py
    title: "SHMAllocationPolicy kernel resource policy"
  - id: src-asgi-wire
    resource: src/py/vertebra/server/_asgi/_wire.py
    title: "ZeroCopySendResponse ASGI wire extension"
tags:
  - naming
  - validator
  - tooling
  - python
completed_at: 2026-12-09T20:39:18Z
blocked_reason: null
---

# Task t22 — Extend PY-07 validator rules in review_setup/validator.py and add unit tests

## Objective & Scope Boundary

Extend `ReviewSetupValidator._check_python_imports` in `tools/scripts/review_setup/validator.py` [^src-validator] so automated `make review-check` runs permanently block regression of the naming anti-patterns eliminated by `t01` through `t21`. Add comprehensive positive and negative unit tests in `src/py/tests/unit/tools/test_review_setup.py` [^src-validator-test]. Do not alter `.agents/` agent files or `areas.toml` here (owned by `ch05`).

## Bounded Read Manifest

- `tools/scripts/review_setup/validator.py:387-484` — `_check_python_imports` AST pass, `allowed_vertebra_classes`, top-level alias check, and `ast.ClassDef` checks.
- `src/py/tests/unit/tools/test_review_setup.py:625-665` — `test_real_repo_review_setup_passes` and `test_python_imports_catches_naming_violations`.
- `src/py/vertebra/server/platform.py:188-198` — `SHMAllocationPolicy` allowlist justification [^src-platform].
- `src/py/vertebra/server/_asgi/_wire.py:22-35` — `ZeroCopySendResponse` allowlist justification [^src-asgi-wire].

## Symbol & Signature Contracts

Keep `ReviewSetupValidator._check_python_imports(self) -> list[ReviewIssue]` signature unchanged and add these checks inside `tools/scripts/review_setup/validator.py`:

1. Explicit domain allowlists next to `allowed_vertebra_classes`:
   - `allowed_shm_classes = {"SHMAllocationPolicy"}` (OS `/dev/shm` and `memfd_create` policy in `vertebra.server.platform`).
   - `allowed_zero_copy_classes = {"ZeroCopySendResponse"}` (ASGI 3.0 `http.response.zerocopysend` wire extension in `vertebra.server._asgi._wire`).
2. `ast.ClassDef` checks across all `.py` and `.pyi` files under `src/py/vertebra/`:
   - Existing: `Vertebra*` (not in `allowed_vertebra_classes`), `*Vtb*`, `Native*`.
   - New: `not cls_name.startswith("_") and cls_name.startswith(("Shm", "SHM")) and cls_name not in allowed_shm_classes` -> emit `ReviewIssue("python_imports", rel_file, node.lineno, f"class '{cls_name}' uses forbidden 'Shm*'/'SHM*' prefix; use a clean domain name (PY-07)")`.
   - New: `cls_name.startswith("ZeroCopy") and cls_name not in allowed_zero_copy_classes` -> emit `ReviewIssue("python_imports", rel_file, node.lineno, f"class '{cls_name}' uses forbidden 'ZeroCopy*' prefix; use a clean domain name (PY-07)")`.
   - New: `cls_name.endswith("_vtb")` -> emit `ReviewIssue("python_imports", rel_file, node.lineno, f"class '{cls_name}' uses forbidden '*_vtb' suffix; use a clean domain name (PY-07)")`.
   - New: `cls_name.startswith("AsyncAdapt_vertebra_")` -> emit `ReviewIssue("python_imports", rel_file, node.lineno, f"class '{cls_name}' uses forbidden 'AsyncAdapt_vertebra_*' prefix; use a clean domain name (PY-07)")`.
3. Extension stub `ast.FunctionDef` and `ast.AsyncFunctionDef` checks when `py_file.suffix == ".pyi"`:
   - Reject any top-level stub function where `node.name.startswith("py_")` -> emit `ReviewIssue("python_imports", rel_file, node.lineno, f"stub function '{node.name}' uses forbidden 'py_*' prefix; expose a clean domain name (PY-07)")`.
4. Top-level compatibility-alias check (`Name = Name` in `tree.body`):
   - Extend the forbidden alias predicate to also flag `alias_name` matching `(alias_name.startswith(("Shm", "SHM")) and alias_name not in allowed_shm_classes)`, `(alias_name.startswith("ZeroCopy") and alias_name not in allowed_zero_copy_classes)`, `alias_name.endswith("_vtb")`, `alias_name.startswith("AsyncAdapt_vertebra_")`, or `(py_file.suffix == ".pyi" and alias_name.startswith("py_"))`.

## Edge Cases & Error Semantics

- Private classes starting with `_` (such as internal `_Shm*` helpers if ever introduced only internally, though none exist after `t08`) are ignored by the public `Shm*`/`SHM*` rule, matching the parent specification's public-class rule.
- `SHMAllocationPolicy` and `ZeroCopySendResponse` pass cleanly in both unit tests and `test_real_repo_review_setup_passes`.
- Nested methods inside classes in `.pyi` files must only be checked when `isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef))` at module top level (`tree.body`), avoiding false positives on methods while catching all module-level extension functions.
- No inline `#` comments in Python code; document rule intent in `_check_python_imports` docstring.

## Public-Seam Test Blueprint

In `src/py/tests/unit/tools/test_review_setup.py`, extend or add parametrized tests through `ReviewSetupValidator(repo).validate(frozenset({"python_imports"}))`:

1. Negative class cases: `ShmWidget`, `SHMQueue`, `ZeroCopyThing`, `OracleContext_vtb`, `AsyncAdapt_vertebra_cursor` each produce a `python_imports` `ReviewIssue` citing `(PY-07)`.
2. Negative stub function case: `src/py/vertebra/_sample.pyi` defining `def py_sign_url() -> str: ...` produces a `python_imports` `ReviewIssue` citing `py_sign_url` and `(PY-07)`.
3. Negative alias cases: top-level `ShmCache = SharedCache`, `ZeroCopyCodec = TypeCodec`, `MSContext_vtb = MSSQLContext`, and `AsyncAdapt_vertebra_conn = SQLAlchemyAsyncConnection` each produce a `python_imports` `ReviewIssue`.
4. Positive allowlist case: `SHMAllocationPolicy` and `ZeroCopySendResponse` produce zero issues.
5. Real-repo regression test: `test_real_repo_review_setup_passes` passes against the renamed repository with zero `python_imports` issues.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/tools/test_review_setup.py -q --tb=short
make review-check
uv run --no-sync ruff check tools/scripts/review_setup/validator.py src/py/tests/unit/tools/test_review_setup.py
uv run --no-sync mypy tools/scripts/review_setup/validator.py src/py/tests/unit/tools/test_review_setup.py
```

## Acceptance Criteria

- `ReviewSetupValidator` rejects public `Shm*`/`SHM*`, `ZeroCopy*`, `*_vtb`, `AsyncAdapt_vertebra_*`, `py_*` stub functions, and matching `X = Y` aliases.
- `SHMAllocationPolicy` and `ZeroCopySendResponse` remain allowlisted and pass cleanly.
- `make review-check` exits `0` against the full renamed codebase.
- All verification commands exit `0`.

## Notes & Discoveries

- Pre-planning AST simulation against HEAD `13bb251` confirmed `SHMAllocationPolicy` (`src/py/vertebra/server/platform.py:188`) and `ZeroCopySendResponse` (`src/py/vertebra/server/_asgi/_wire.py:22`) are the only two legitimate domain classes outside the 161-symbol rename register that match `SHM*` or `ZeroCopy*`.

[^src-validator]: `tools/scripts/review_setup/validator.py` — PY-07 naming and bundle structural validator.
[^src-validator-test]: `src/py/tests/unit/tools/test_review_setup.py` — Review setup validator unit test suite.
[^src-platform]: `src/py/vertebra/server/platform.py` — SHMAllocationPolicy kernel resource policy.
[^src-asgi-wire]: `src/py/vertebra/server/_asgi/_wire.py` — ZeroCopySendResponse ASGI wire extension.
