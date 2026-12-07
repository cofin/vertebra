---
type: Task
id: "ch10-tests-data:t10"
chapter_id: ch10-tests-data
title: "Remove tests of deleted defensive branches"
description: "Delete rowcount-normalization and impossible-type tests whose production guard ch04 or ch05 removed."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t02"
  - "ch10-tests-data:t08"
read_set:
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
  - src/py/tests/unit/db/test_postgres_native_arrow_streams.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
  - src/py/tests/unit/db/test_postgres_native_arrow_streams.py
tests:
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
  - src/py/tests/unit/db/test_postgres_native_arrow_streams.py
estimated_loc: 200
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T06:55:00Z"
last_verified_commit: 50cda042
last_reviewed_commit: bc69d87d
verification_evidence: "Audited all 6 defensive-branch candidates; all 6 map to live production guards and were kept (0 edits); 3468 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: 50cda042
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root cleanup spec, R1-R9 and Owner Approval Register"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
    title: "Chapter rules, keep list, and target layout"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md
    title: "Scout audit of database and extension tests"
tags:
  - tests
  - sqlspec
  - defensive-branch
---

# Remove tests of deleted defensive branches

## Objective & Scope Boundary

Delete each defensive-branch test whose production guard no longer exists. Keep the test when the guard is still in the code. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py`
- `src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py`
- `src/py/tests/unit/db/test_postgres_native_arrow_streams.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Candidates: `test_sqlspec_driver_dispatch.py::test_{sync,async}_dispatch_execute_many_normalizes_bool_and_negative_rowcount`, `::test_{sync,async}_cache_hit_normalizes_rowcount_and_lastrowid`, `test_sqlspec_shm_proxy.py::test_proxy_drivers_resolve_rowcount_and_last_inserted_id`, and `test_postgres_native_arrow_streams.py::test_arrow_count_rejects_negative_bool_and_conflicting_row_metadata`.
- For each candidate, find the guard it exercises with `git grep -n` in `src/py/vertebra`. Delete the test, or its parametrize cases, only when the guard is gone.
- A guard that still exists keeps its test. List it in the commit message so ch12 sees the remaining branch.
- If ch04 or ch05 already deleted a candidate test with its guard, there is nothing to do for it.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Guard removed | Candidate test | Deleted with no coverage of a live branch lost. |
| Guard present | Candidate test | Kept and listed. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py src/py/tests/unit/db/test_postgres_native_arrow_streams.py -q --tb=short -n auto
```

## Acceptance Criteria

- Every remaining defensive-branch test maps to a guard that exists in production code.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
