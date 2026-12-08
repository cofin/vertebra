---
type: Task
id: "ch10-tests-data:t08"
chapter_id: ch10-tests-data
title: "Replace SQLSpec cache-hit executor identity pins"
description: "Delete executor-identity pins and rewrite hook-override tests onto observable calls."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t02"
read_set:
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
tests:
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
estimated_loc: 300
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T06:55:00Z"
last_verified_commit: 4fdf7dd0
last_reviewed_commit: bc69d87d
verification_evidence: "SQLSpec cache-hit executor identity pins replaced with observable call checks; 1103 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: 4fdf7dd0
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
  - private-coupling
---

# Replace SQLSpec cache-hit executor identity pins

## Objective & Scope Boundary

Remove tests that pin private executor identity and state-tuple length. Sibling `*_makes_one_*_call` tests already cover the cache-hit behavior. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py`
- `src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py`
- `src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py`
- `src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Delete `test_sqlspec_vtb_stacks.py::test_oracle_cache_hit_executor_is_registered` and `test_sqlspec_bigquery_adapter.py::test_bigquery_cache_hit_executor_is_registered`.
- Rewrite `test_sqlspec_driver_dispatch.py::test_{sync,async}_subclass_overriding_watched_hook_declines_executor` so the overriding hook counts its calls and one cached `execute` invokes it once.
- Rewrite `test_{sync,async}_cache_hit_executor_registration_follows_hook_overrides` to assert the `set_cached_statement_executor` return value and the one-call result, not `_cache_hit_executor is ...` or `len(_cache_hit_state) == 3`.
- Audit the remaining assertions on `_cache_hit_state`, `_cache_hit_executor`, `_stmt_cache_enabled`, `_BrokerLeasePlan`, and `_pending_session_attrs` in these files. Assertions on them go; setup that reaches a private stays only when no public seam exists.
- If ch05 already renamed or removed one of these privates, follow the current code and record the change under Notes in the commit message.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Identity pins gone | `git grep -n '_cache_hit_executor is' src/py/tests/unit/extensions` | No hits. |
| Hook override | Subclass overrides a watched hook, runs one cached execute | Override call count equals 1. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py -q --tb=short -n auto
```

## Acceptance Criteria

- No test asserts executor identity or state-tuple length.
- Hook-override behavior stays covered through call counts.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
