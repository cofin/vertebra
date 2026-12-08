---
type: Task
id: "ch11-tests-core:t04"
chapter_id: ch11-tests-core
title: "Delete the unused integration storage fixture package"
description: "Remove src/py/tests/integration/storage, whose 16 fixtures have no user, and fix its two references."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - src/py/tests/integration/storage/conftest.py
  - .agents/bundles/knowledge/domains/storage/object-storage.md
  - tools/benchmarks/fixtures.py
files:
  - src/py/tests/integration/storage/conftest.py
  - src/py/tests/integration/storage/__init__.py
  - .agents/bundles/knowledge/domains/storage/object-storage.md
  - tools/benchmarks/fixtures.py
tests: []
estimated_loc: 200
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T08:15:41Z"
last_verified_commit: 33a34fa1
last_reviewed_commit: 5883c08c
verification_evidence: "Fast Chapter Gate green (ruff, strict mypy 442/442 files, 15,999 collected, 374 passed, review_setup validate)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T08:29:44Z"
commit: 33a34fa1
sources:
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
  - id: object-storage
    resource: .agents/bundles/knowledge/domains/storage/object-storage.md
    title: "Object storage domain chapter"
tags:
  - tests
  - dead-code
  - storage
---

# Delete the unused integration storage fixture package

## Objective & Scope Boundary

Delete `src/py/tests/integration/storage/`. The directory holds only `__init__.py` and a `conftest.py` with 16 fixtures, and `git grep -w` finds no test that requests any of them [^scout-tests-other].

Class: `equivalent`.

## Bounded Read Manifest

- `src/py/tests/integration/storage/conftest.py`
- `.agents/bundles/knowledge/domains/storage/object-storage.md` (frontmatter source `tests-storage-integration`, the "emulator fixtures live in" clause, and the footnote)
- `tools/benchmarks/fixtures.py::build_storage_config` docstring

## Contracts & Edge Cases

- Re-prove deadness first: for each fixture name in `conftest.py`, `git grep -n -w <name> -- src/py/tests ':!src/py/tests/integration/storage'` returns nothing.
- In `object-storage.md`, remove the `tests-storage-integration` source entry, its footnote, and the "emulator fixtures live in" clause. Keep the sentence grammatical.
- In `tools/benchmarks/fixtures.py`, reword the docstring line that names the deleted conftest so it describes the constructor fields directly. Change no code.

## Test Matrix

| Check | Expectation |
| --- | --- |
| `pytest src/py/tests/integration --collect-only -q` | collects the same test count as before |
| `python -m tools.scripts.review_setup validate` | passes (no broken bundle source) |

## Verification

```bash
git grep -n "integration/storage" ; test $? -eq 1
uv run --no-sync pytest src/py/tests/integration --collect-only -q
uv run --no-sync python -m tools.scripts.review_setup validate
```

## Acceptance Criteria

- `src/py/tests/integration/storage/` no longer exists.
- `git grep -n "integration/storage"` returns nothing.

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^object-storage]: `.agents/bundles/knowledge/domains/storage/object-storage.md` — Object storage domain chapter.
