---
type: Task
id: "t02"
chapter_id: ch02-test-suite-debloat
title: "Delete AST, import-boundary, MRO/slots, and scattered export tests"
description: "Delete 3 test_import_boundaries.py AST suites, the 600-LOC _GcFalseAstAuditor in test_typing.py, and scattered getsource/MRO/slots/__all__ structural tests."
status: stable
state: completed
priority: 1
depends_on: ["t01"]
worksheet_format: compact
verification_strategy: regression_tdd
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
commit: b47d4f0a
claimed_by: null
claimed_at: null
estimated_loc: 180
read_set:
  - "src/py/tests/unit/test_typing.py:685-1290"
  - "src/py/tests/unit/test_import_boundaries.py:1-80"
files:
  - "src/py/tests/unit/test_typing.py"
tests:
  - "src/py/tests/unit/test_typing.py"
---
# Delete AST, import-boundary, MRO/slots, and scattered export tests

## Objective & Scope Boundary

Delete `unit/test_import_boundaries.py`, `unit/extensions/test_import_boundaries.py`, `unit/db/test_import_boundaries.py`, `_GcFalseAstAuditor` (`unit/test_typing.py:690-1285`), and scattered `inspect.getsource`, `ast.parse`, `__mro__`, `__slots__`, and sorted-`__all__` boilerplate tests (~40 files, skipping files owned by Lanes 1–4).

## Bounded Read Manifest

- `src/py/tests/unit/test_typing.py:685-1290`
- `src/py/tests/unit/test_import_boundaries.py:1-80`

## Contracts & Edge Cases

Add 1 concise parametrized PEP 562 lazy-export resolution smoke test and 1 subprocess check that `supervisor._worker` imports neither `click` nor `vertebra.cli`. Wheel isolation stays enforced by `tools/scripts/verify_wheels.py`.

## Test Matrix

Run `pytest -q src/py/tests/unit/test_typing.py` and affected unit directories.

## Verification

```sh
uv run --no-sync pytest -q src/py/tests/unit/test_typing.py
```

## Acceptance Criteria

- [x] Pure AST/source-structure tests deleted (~3,200+ LOC cut) while behavioral typing and lazy-export tests pass.
