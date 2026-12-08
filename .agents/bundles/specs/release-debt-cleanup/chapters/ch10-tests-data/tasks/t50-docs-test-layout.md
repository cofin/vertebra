---
type: Task
id: "ch10-tests-data:t50"
chapter_id: ch10-tests-data
title: "Document the db and extension test layout"
description: "Describe the per-engine test layout in the test matrix and sweep for stale references."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch10-tests-data:t30"
  - "ch10-tests-data:t49"
read_set:
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/testing/index.md
  - .agents/bundles/specs/release-debt-cleanup/spec.md
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/testing/index.md
  - .agents/bundles/specs/release-debt-cleanup/spec.md
tests: []
estimated_loc: 120
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T06:55:00Z"
last_verified_commit: 4e0a8876
last_reviewed_commit: bc69d87d
verification_evidence: "Documented mirrored db/extension layout in polyglot-test-matrix.md and testing/index.md; 0 missing test paths; Fast Chapter Gate + strict mypy (180 files) green"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: 4e0a8876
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
  - id: test-matrix
    resource: .agents/bundles/knowledge/testing/polyglot-test-matrix.md
    title: "Test matrix cited source paths"
tags:
  - tests
  - docs
  - okf
---

# Document the db and extension test layout

## Objective & Scope Boundary

Record the new db and extension test layout in the testing knowledge chapter and confirm no stale path remains. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `.agents/bundles/knowledge/testing/polyglot-test-matrix.md`
- `.agents/bundles/knowledge/testing/index.md`
- `.agents/bundles/specs/release-debt-cleanup/spec.md`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Add a short layout section to `polyglot-test-matrix.md`: `db/adapters/<engine>/`, `db/{driver,dialer,dbapi}/`, `extensions/<package>/`, `_doubles.py` modules, `_pipeline_contract.py`, the `settle` twin idiom, and the two `test_import_boundaries.py` files[^test-matrix].
- Run `git grep -n -E 'tests/unit/(db|extensions)/test_' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'` and confirm every hit names a file that exists.
- Keep the matrix `sources:` list 1:1 with its footnotes.
- CHANGELOG gets no entry for test moves. The PA-26 line ships with `t30`.
- Root spec section 3 marks the `polyglot-test-matrix.md` row documented for ch10.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| No stale paths | The grep above | Every hit exists on disk. |
| Bundle valid | `/flow:validate` | Passes. |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/db src/py/tests/unit/extensions
uv run --no-sync pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q
git grep -n -E 'tests/unit/(db|extensions)/test_' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup' | cut -d: -f3- | grep -oE 'src/py/tests/unit/(db|extensions)/[A-Za-z0-9_/]+\.py' | sort -u | while read p; do test -e "$p" || echo "missing $p"; done
```

## Acceptance Criteria

- The test matrix documents the layout.
- No reference names a missing test file.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix cited source paths.
