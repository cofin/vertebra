---
type: Task
id: "ch10-tests-data:t30"
chapter_id: ch10-tests-data
title: "Delete style and tombstone source scanners"
description: "Remove the PA-26 candidate scanners from the two import-boundary files and keep the import-boundary gates."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t28"
  - "ch10-tests-data:t29"
read_set:
  - src/py/tests/unit/db/test_import_boundaries.py
  - src/py/tests/unit/extensions/test_import_boundaries.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_import_boundaries.py
  - src/py/tests/unit/extensions/test_import_boundaries.py
  - CHANGELOG.md
tests:
  - src/py/tests/unit/db/test_import_boundaries.py
  - src/py/tests/unit/extensions/test_import_boundaries.py
estimated_loc: 600
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T06:55:00Z"
last_verified_commit: 7115d99d
last_reviewed_commit: bc69d87d
verification_evidence: "PA-26 style and tombstone source scanners removed + CHANGELOG entry; 213 passed; pre-move baseline 9187 locked"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: 7115d99d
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
  - import-boundaries
  - owner-approval
---

# Delete style and tombstone source scanners

## Objective & Scope Boundary

Delete the PA-26 approved style and tombstone source scanners listed in `t28` and `t29`[^root-spec]. Every import-boundary gate stays, including `test_sqlspec_package_uses_public_driver_and_result_seams` and the `sqlspec.adapters` import ban split out of `test_core_adapter_data_dictionaries_slots_bases_and_import_hygiene`. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/db/test_import_boundaries.py`
- `src/py/tests/unit/extensions/test_import_boundaries.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Delete every test in the PA-26 candidate section of `db/test_import_boundaries.py` and `extensions/test_import_boundaries.py` (including only the `__slots__`/`__future__` pin half split out of `test_core_adapter_data_dictionaries_slots_bases_and_import_hygiene`).
- Keep every test in the kept-gate sections. They encode architecture rules that lint does not check, including `test_sqlspec_package_uses_public_driver_and_result_seams`, the `sqlspec.adapters` import ban, and the permanent thread-offload, Cargo-dependency, and crate-`dbapi` gates.
- `test_queues_config_has_no_function_scoped_imports` is not a candidate; `ch12-tooling-enforcement:t23` removes it when `PLC0415` lands.
- Add one `CHANGELOG.md` line under the unreleased internal section stating that style and tombstone source scanners left the unit suite.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Candidates gone | Candidate section | Empty and removed. |
| Gates pass | Targeted pytest | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_import_boundaries.py src/py/tests/unit/extensions/test_import_boundaries.py -q --tb=short
```

## Acceptance Criteria

- Only import-boundary gates remain in the two files.
- The CHANGELOG line exists.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
