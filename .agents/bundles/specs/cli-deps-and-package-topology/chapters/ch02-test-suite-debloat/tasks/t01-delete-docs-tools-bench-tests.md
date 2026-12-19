---
type: Task
id: "t01"
chapter_id: ch02-test-suite-debloat
title: "Delete doc, redundant tool/meta, and benchmark tooling tests"
description: "Delete 4 doc/docstring test files, 5 redundant tool/meta test files, 23 benchmark tooling test files, 3 embedded microbench tests, and drop 3 benchmark-test lines from Makefile."
status: stable
state: completed
priority: 1
depends_on: []
worksheet_format: compact
verification_strategy: regression_tdd
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
commit: b47d4f0a
claimed_by: null
claimed_at: null
estimated_loc: 150
read_set:
  - "Makefile:668-698"
  - "src/py/tests/unit/extensions/sqlspec/test_storage.py:1540-1640"
files:
  - "Makefile"
  - "src/py/tests/unit/extensions/sqlspec/test_storage.py"
tests: []
---
# Delete doc, redundant tool/meta, and benchmark tooling tests

## Objective & Scope Boundary

Delete `src/py/tests/unit/docs/test_examples.py`, `unit/tools/test_{docs_tooling,cli_docs,public_docstrings,review_setup,check_extras,check_package_metadata}.py`, `unit/build/packaging/test_pgo.py`, `unit/db/test_conformance_gate.py`, all 22 benchmark test files in `unit/tools/`, `integration/db/test_postgres_benchmarks.py`, and the 3 embedded microbench tests in `unit/extensions/sqlspec/test_storage.py:1544-1635`. Move `unit/tools/test_build_server_binary.py` to `unit/build/packaging/test_build_server_binary.py` and remove the now-empty `unit/docs/` and `unit/tools/` dirs.

## Bounded Read Manifest

- `Makefile:668-698`
- `src/py/tests/unit/extensions/sqlspec/test_storage.py:1540-1640`

## Contracts & Edge Cases

Drop `Makefile:671,677,693` benchmark-test commands while keeping `make bench` and `tools/benchmarks/` runnable. Keep `unit/db/test_optional_driver_wheels.py` and `unit/build/packaging/test_extension_wheels.py`.

## Test Matrix

Run pytest on `unit/build/packaging/` and `unit/extensions/sqlspec/test_storage.py`.

## Verification

```sh
uv run --no-sync pytest -q src/py/tests/unit/build/packaging src/py/tests/unit/extensions/sqlspec/test_storage.py
```

## Acceptance Criteria

- [ ] All 32 low-signal doc/tool/benchmark test files removed (~15,480 LOC cut) and remaining suites pass.
