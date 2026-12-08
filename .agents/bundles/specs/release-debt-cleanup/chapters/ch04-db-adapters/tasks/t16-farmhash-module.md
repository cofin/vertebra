---
type: Task
id: "ch04-db-adapters:t16"
chapter_id: ch04-db-adapters
title: "Move FarmHash to spanner/_farmhash.py"
description: "Pure move of the FarmHash Fingerprint64 implementation out of spanner/queue.py into spanner/_farmhash.py, the single copy ch05 imports."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch04-db-adapters:t15"
read_set:
  - "src/py/vertebra/db/adapters/spanner/queue.py::farm_fingerprint64"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py::farmhash_fingerprint64"
files:
  - src/py/vertebra/db/adapters/spanner/_farmhash.py
  - src/py/vertebra/db/adapters/spanner/queue.py
tests:
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
estimated_loc: 200
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: 67a75ed7
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: 67a75ed7
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register and Classification Contract"
tags:
  - adapters
  - spanner
  - deduplication
  - file-split
---

# Move FarmHash to `spanner/_farmhash.py`

## Objective & Scope Boundary

Make `spanner/_farmhash.py` the one FarmHash implementation. `ch05-sqlspec` replaces its own copy in `extensions/sqlspec/adapters/spanner/core.py` with an import from this module. Class `equivalent`; pure move. [^scout-db-adapters] [^chapter-spec] [^root-spec]

## Bounded Read Manifest

- `spanner/queue.py` from the `_FARMHASH_*` constants through `farm_fingerprint64`.
- The sqlspec copy, read only, to confirm it matches.

## Contracts & Edge Cases

- Move `_FARMHASH_MASK64`, `_FARMHASH_K0`, `_FARMHASH_K1`, `_FARMHASH_K2`, every `_farmhash_*` helper, and `farm_fingerprint64` to `_farmhash.py`.
- `_farmhash.py` declares `__all__ = ("farm_fingerprint64",)`.
- `spanner/queue.py` imports `farm_fingerprint64` and keeps it in `__all__`.
- Do not edit `extensions/sqlspec/**`; ch05 owns that change.
- Rust boundary: FarmHash runs once per enqueue. No Rust counterpart exists, and porting it is out of scope (planner notes).

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Reference vectors | `test_farm_fingerprint64_matches_google_reference_vectors` | Pass unchanged |
| Shard id | `compute_spanner_shard_id` | Same shard |
| Import path | `from vertebra.db.adapters.spanner.queue import farm_fingerprint64` | Imports |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_spanner_queue_and_cdc.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/spanner/_farmhash.py src/py/vertebra/db/adapters/spanner/queue.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/spanner/_farmhash.py src/py/vertebra/db/adapters/spanner/queue.py && uv run --no-sync mypy src/py/vertebra/db/adapters/spanner/_farmhash.py src/py/vertebra/db/adapters/spanner/queue.py
```

## Acceptance Criteria

- `git grep -n '_farmhash_rot64' src/py/vertebra/db` shows only `spanner/_farmhash.py`.
- `git diff -M` shows a move with no body edits.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register and Classification Contract.
