---
type: Task
id: "ch10-tests-data:t49"
chapter_id: ch10-tests-data
title: "Verify native-drivers-expansion alignment to the engine layout"
description: "Verify zero remaining flat-path references in native-drivers-expansion and fix any stray path to match the per-engine directory layout."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch10-tests-data:t37"
read_set:
  - .agents/bundles/specs/native-drivers-expansion/spec.md
  - .agents/bundles/specs/native-drivers-expansion/chapters/ch01-databricks/spec.md
  - .agents/bundles/specs/native-drivers-expansion/chapters/ch02-mongodb/spec.md
  - .agents/bundles/specs/native-drivers-expansion/chapters/ch03-db2/spec.md
  - .agents/bundles/specs/native-drivers-expansion/chapters/ch04-sybase/spec.md
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - .agents/bundles/specs/native-drivers-expansion/spec.md
  - .agents/bundles/specs/native-drivers-expansion/chapters/ch01-databricks/spec.md
  - .agents/bundles/specs/native-drivers-expansion/chapters/ch02-mongodb/spec.md
  - .agents/bundles/specs/native-drivers-expansion/chapters/ch03-db2/spec.md
  - .agents/bundles/specs/native-drivers-expansion/chapters/ch04-sybase/spec.md
  - .agents/bundles/specs/native-drivers-expansion/chapters/*/tasks/*.md
tests: []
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
last_verified_commit: 77fe92be
last_reviewed_commit: bc69d87d
verification_evidence: "Verified zero flat engine test paths remain in specs/native-drivers-expansion/ (0 edits needed)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: 77fe92be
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
  - docs
  - layout
---

# Verify native-drivers-expansion alignment to the engine layout

## Objective & Scope Boundary

`native-drivers-expansion` aligns directly to the post-cleanup `db/adapters/<engine>/` layout in `plan_revision: 4`. Verify zero remaining flat-path references across its spec, chapters, and task worksheets, and rewrite any stray flat path found. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `.agents/bundles/specs/native-drivers-expansion/spec.md`
- `.agents/bundles/specs/native-drivers-expansion/chapters/ch01-databricks/spec.md`
- `.agents/bundles/specs/native-drivers-expansion/chapters/ch02-mongodb/spec.md`
- `.agents/bundles/specs/native-drivers-expansion/chapters/ch03-db2/spec.md`
- `.agents/bundles/specs/native-drivers-expansion/chapters/ch04-sybase/spec.md`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Planned files `src/py/tests/unit/db/test_<engine>_<module>.py` become `src/py/tests/unit/db/adapters/<engine>/test_<module>.py` for `databricks`, `mongodb`, `db2`, and `sybase`. For example, `test_mongodb_sync_driver.py` becomes `adapters/mongodb/test_driver.py` with sync and async parametrized per this chapter's twin rule.
- Each new engine directory in that plan gets `__init__.py` in the task that creates its first test file.
- Paths this chapter moved (`test_db_unified_driver_contracts.py` and `test_db_capabilities_and_purity_gates.py`) already point at `db/driver/` from their move tasks; verify with grep.
- `test_optional_driver_wheels.py` and `test_conformance_gate.py` keep their `db/` root paths.
- Rewrite in present tense. Do not add notes about the change.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| No flat engine paths | `git grep -n -E 'tests/unit/db/test_(mongodb|db2|sybase|databricks)_' .agents/bundles/specs/native-drivers-expansion` | No hits. |

## Verification

```bash
git grep -n -E 'tests/unit/db/test_(mongodb|db2|sybase|databricks)_' .agents/bundles/specs/native-drivers-expansion; test $? -eq 1
```

## Acceptance Criteria

- Every native-drivers-expansion unit test path uses `db/adapters/<engine>/`.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
