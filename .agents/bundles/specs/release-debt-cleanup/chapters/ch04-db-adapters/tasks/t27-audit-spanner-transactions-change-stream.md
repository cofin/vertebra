---
type: Task
id: "ch04-db-adapters:t27"
chapter_id: ch04-db-adapters
title: "Cut twin duplication and broad catch in Spanner transactions, change stream, and mutations"
description: "Extract _SpannerSnapshotBase and _SpannerTransactionBase in transactions.py, narrow except ValueError and deduplicate helpers in change_stream.py, and share private _write classmethod in mutations.py."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/spanner/transactions.py"
  - "src/py/vertebra/db/adapters/spanner/change_stream.py"
  - "src/py/vertebra/db/adapters/spanner/mutations.py"
files:
  - src/py/vertebra/db/adapters/spanner/transactions.py
  - src/py/vertebra/db/adapters/spanner/change_stream.py
  - src/py/vertebra/db/adapters/spanner/mutations.py
tests:
  - src/py/tests/unit/db/test_spanner.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
estimated_loc: 180
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: f891b9f3
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: f891b9f3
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
  - duplication
  - errors
---

# Cut twin duplication and broad catch in Spanner transactions, change stream, and mutations

## Objective & Scope Boundary

Apply concrete R2 and R3 cuts across `spanner/transactions.py`, `spanner/change_stream.py`, and `spanner/mutations.py`. Class `equivalent` or internal `behavior_change`. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/spanner/transactions.py`: `SyncSpannerSnapshot`/`AsyncSpannerSnapshot` and `SyncSpannerTransaction`/`AsyncSpannerTransaction`.
- `src/py/vertebra/db/adapters/spanner/change_stream.py:268-273,338-352,404-419,472-479,545-552`: `except Exception: pass` around JSON decode and duplicated record/poll setup blocks.
- `src/py/vertebra/db/adapters/spanner/mutations.py:94-152`: `insert`, `update`, `insert_or_update`, `replace` factory classmethods.

## Contracts & Edge Cases

- `spanner/transactions.py`: extract `_SpannerSnapshotBase[DriverT]` and `_SpannerTransactionBase[DriverT, HandleT, CursorT]` to share identical no-I/O members (~125 LOC dedup). Keep `StalenessBound` user-input checks intact.
- `spanner/change_stream.py`:
  - At `:268-273`: narrow `except Exception: pass` to `except ValueError:` around `decode_json(col_val)` only, moving `_parse_mapping` outside the `try` block.
  - Extract `_build_data_change_record` to deduplicate `:338-352` and `:404-419`.
  - Extract `_prepare_poll` to deduplicate `:472-479` and `:545-552`.
- `spanner/mutations.py:94-152`: extract an optional private `_write` classmethod backing `insert`, `update`, `insert_or_update`, and `replace` while preserving all user-input validation on `Mutation`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Snapshots and transactions | Sync and async Spanner suites | Identical behavior via `_SpannerSnapshotBase` and `_SpannerTransactionBase` |
| Change stream JSON decode | Valid JSON, non-JSON string, malformed mapping | `ValueError` handled on `decode_json` only; `_parse_mapping` errors propagate |
| Mutations | `insert`, `update`, `insert_or_update`, `replace` | Identical `Mutation` instances and validation errors |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_spanner.py src/py/tests/unit/db/test_spanner_queue_and_cdc.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/spanner/transactions.py src/py/vertebra/db/adapters/spanner/change_stream.py src/py/vertebra/db/adapters/spanner/mutations.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/spanner/transactions.py src/py/vertebra/db/adapters/spanner/change_stream.py src/py/vertebra/db/adapters/spanner/mutations.py && uv run --no-sync mypy src/py/vertebra/db/adapters/spanner/transactions.py src/py/vertebra/db/adapters/spanner/change_stream.py src/py/vertebra/db/adapters/spanner/mutations.py
```

## Acceptance Criteria

- `spanner/transactions.py` defines `_SpannerSnapshotBase` and `_SpannerTransactionBase`.
- `spanner/change_stream.py` narrows `:268-273` to `except ValueError:` around `decode_json(col_val)` only and shares `_build_data_change_record` and `_prepare_poll`.
- Listed tests pass unchanged.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
