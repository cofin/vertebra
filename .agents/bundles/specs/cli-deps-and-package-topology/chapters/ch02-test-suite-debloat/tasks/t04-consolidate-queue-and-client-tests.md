---
type: Task
id: "t04"
chapter_id: ch02-test-suite-debloat
title: "Consolidate queue backend and test client monoliths"
description: "Parametrize test_queue_backends_and_channels.py across backends and unify duplicate sync/async pairs in unit/testing/test_client.py."
status: stable
state: completed
priority: 1
depends_on: ["t03"]
worksheet_format: compact
verification_strategy: regression_tdd
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
commit: e053680c
claimed_by: null
claimed_at: null
estimated_loc: 240
read_set:
  - "src/py/tests/unit/framework/test_queue_backends_and_channels.py:1-120"
  - "src/py/tests/unit/testing/test_client.py:1-120"
files:
  - "src/py/tests/unit/framework/test_queue_backends_and_channels.py"
  - "src/py/tests/unit/testing/test_client.py"
tests:
  - "src/py/tests/unit/framework/test_queue_backends_and_channels.py"
  - "src/py/tests/unit/testing/test_client.py"
---
# Consolidate queue backend and test client monoliths

## Objective & Scope Boundary

Rewrite repetitive per-backend copy-paste blocks in `test_queue_backends_and_channels.py` into a parametrized `QueueBackend` contract suite, and unify the 18 duplicate sync/async test pairs in `unit/testing/test_client.py`.

## Bounded Read Manifest

- `src/py/tests/unit/framework/test_queue_backends_and_channels.py:1-120`
- `src/py/tests/unit/testing/test_client.py:1-120`

## Contracts & Edge Cases

CRITICAL: Preserve `-k` test name substrings required by `Makefile:328,336` (`redis`, `valkey`) and `ci-full.yml:358` (`shared_queue`, `default_kind_by_platform`).

## Test Matrix

Run both files directly AND verify the exact `Makefile` and `ci-full.yml` `-k` filters collect and pass.

## Verification

```sh
uv run --no-sync pytest -q src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/testing/test_client.py && uv run --no-sync pytest -q src/py/tests/unit/framework/test_queue_backends_and_channels.py -k 'shared_queue or default_kind_by_platform'
```

## Acceptance Criteria

- [x] ~3,300 LOC removed across both monoliths with all CI `-k` filters green.
