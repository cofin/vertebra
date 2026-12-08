---
type: Task
id: "ch04-db-adapters:t17"
chapter_id: ch04-db-adapters
title: "Split spanner/queue.py into schema, SQL, and stores"
description: "Pure move of Spanner queue DDL into spanner/_queue_schema.py and the _build_* and render helpers into spanner/_queue_sql.py, leaving the stores in queue.py."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch04-db-adapters:t16"
read_set:
  - src/py/vertebra/db/adapters/spanner/queue.py
files:
  - src/py/vertebra/db/adapters/spanner/_queue_schema.py
  - src/py/vertebra/db/adapters/spanner/_queue_sql.py
  - src/py/vertebra/db/adapters/spanner/queue.py
tests:
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
estimated_loc: 900
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: e0af6437
last_reviewed_commit: 5f5ca22b
verification_evidence: "66 Spanner queue/CDC tests passed; schema (188 LOC) and SQL builders (780 LOC) split out cleanly. Keep reason: spanner/queue.py stands at 1,679 LOC because _BaseSpannerQueueStore and the Sync/Async store twins stay together verbatim without code generation."
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: e0af6437
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - spanner
  - file-split
---

# Split `spanner/queue.py` into schema, SQL, and stores

## Objective & Scope Boundary

Cut `spanner/queue.py` (2,736 lines) down to the store classes and receipt helpers. Class `equivalent`; pure move. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- `spanner/queue.py` top to bottom.

## Contracts & Edge Cases

- `_queue_schema.py` holds `SPANNER_QUEUE_STORE_DDL_GOOGLESQL` and `SPANNER_QUEUE_STORE_DDL_SPANGRES`.
- `_queue_sql.py` holds `_compile_spanner_pg_template`, `_render_spanner_sql`, `_encode_payload`, `_decode_payload`, `_normalize_status_filter`, `_row_to_entry`, and every `_build_*` function.
- `queue.py` keeps `_BaseSpannerQueueStore`, both store classes, `compute_spanner_shard_id`, and the receipt-handle functions, and re-exports the DDL names in `__all__`.
- Import cycles are solved with `TYPE_CHECKING`; no function-local imports.
- No body changes.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| DDL import path | `from vertebra.db.adapters.spanner.queue import SPANNER_QUEUE_STORE_DDL_GOOGLESQL` | Imports |
| Queue behavior | existing queue tests | Pass unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_spanner_queue_and_cdc.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/spanner/_queue_schema.py src/py/vertebra/db/adapters/spanner/_queue_sql.py src/py/vertebra/db/adapters/spanner/queue.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/spanner/_queue_schema.py src/py/vertebra/db/adapters/spanner/_queue_sql.py src/py/vertebra/db/adapters/spanner/queue.py && uv run --no-sync mypy src/py/vertebra/db/adapters/spanner/_queue_schema.py src/py/vertebra/db/adapters/spanner/_queue_sql.py src/py/vertebra/db/adapters/spanner/queue.py
```

## Acceptance Criteria

- `spanner/queue.py` is below 1,400 lines.
- `git diff -M` shows moves with no body edits.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
