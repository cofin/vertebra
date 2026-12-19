---
type: Task
id: "t03"
chapter_id: ch02-test-suite-debloat
title: "Prune typed-param TypeError, private-helper, and trivial-default tests"
description: "Delete ~150 cast('Any', ...) typed-param TypeError checks, C-type setattr checks, direct private-_helper tests, trivial default fragments, and fold tiny <120 LOC files."
status: stable
state: completed
priority: 1
depends_on: ["t02"]
worksheet_format: compact
verification_strategy: regression_tdd
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
commit: b47d4f0a
claimed_by: null
claimed_at: null
estimated_loc: 220
read_set:
  - "src/py/tests/unit/framework/test_ssr.py:35-125"
  - "src/py/tests/unit/db/adapters/oracle/test_driver.py:100-120"
files:
  - "src/py/tests/unit/framework/test_ssr.py"
  - "src/py/tests/unit/db/adapters/oracle/test_driver.py"
tests:
  - "src/py/tests/unit/framework/test_ssr.py"
  - "src/py/tests/unit/db/adapters/oracle/test_driver.py"
---
# Prune typed-param TypeError, private-helper, and trivial-default tests

## Objective & Scope Boundary

Prune low-signal typed-param `TypeError`, C-type `setattr`, direct private-`_helper` (e.g. `spanner/test_queue.py:1765,1939`, `django/test_orm.py:1260`, `litestar/test_offload.py:341,476`), and trivial default/repr tests across untouched Python test files, folding tiny `<120`-LOC fragment files into sibling test modules.

## Bounded Read Manifest

- `src/py/tests/unit/framework/test_ssr.py:35-125`
- `src/py/tests/unit/db/adapters/oracle/test_driver.py:100-120`

## Contracts & Edge Cases

Keep genuine immutability checks (`FrozenDict`, read-only `memoryview`) and untrusted-boundary validation checks. Do not touch files owned by Lanes 1–4.

## Test Matrix

Run pytest on modified unit test directories.

## Verification

```sh
uv run --no-sync pytest -q src/py/tests/unit/framework/test_ssr.py src/py/tests/unit/db/adapters/oracle/test_driver.py
```

## Acceptance Criteria

- [ ] ~2,500+ LOC of trivial negative and private-helper tests removed with all remaining tests passing.
