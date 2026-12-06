---
type: Task
id: "ch04-db-adapters:t15"
chapter_id: ch04-db-adapters
title: "Shared SQL queue row helpers"
description: "Move _serialize_headers, _parse_headers, _to_optional_bytes, _to_optional_int, _row_to_reservation, and _parse_table_identifier copies into db/driver/_queue_rows.py."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch04-db-adapters:t14"
read_set:
  - "src/py/vertebra/db/adapters/postgres/queue.py::_parse_headers"
  - "src/py/vertebra/db/adapters/oracle/queue.py::_parse_headers"
  - "src/py/vertebra/db/adapters/spanner/queue.py::_parse_headers"
  - "src/py/vertebra/db/adapters/postgres/queue.py::_parse_table_identifier"
  - "src/py/vertebra/db/adapters/oracle/queue.py::_parse_table_identifier"
  - "src/py/vertebra/db/adapters/postgres/queue.py::_row_to_reservation"
  - "src/py/vertebra/db/adapters/oracle/queue.py::_row_to_reservation"
  - "src/py/vertebra/db/adapters/spanner/queue.py::_row_to_reservation"
files:
  - src/py/vertebra/db/driver/_queue_rows.py
  - src/py/vertebra/db/adapters/postgres/queue.py
  - src/py/vertebra/db/adapters/oracle/queue.py
  - src/py/vertebra/db/adapters/spanner/queue.py
tests:
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/test_oracle_context_notify_and_queues.py
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
estimated_loc: 220
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: 54aa8024
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: 54aa8024
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - queues
  - deduplication
---

# Shared SQL queue row helpers

## Objective & Scope Boundary

Keep one copy of each SQL queue row helper in `db/driver/_queue_rows.py`. Class `equivalent`. `framework/queues/_sql.py` belongs to ch02 and to a higher layer, so `db/` does not import it. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- The helper functions named in `read_set` in all three queue modules.

## Contracts & Edge Cases

- `_queue_rows.py` exports `serialize_headers`, `parse_headers`, `to_optional_bytes`, `to_optional_int`, `row_to_reservation`, and `parse_table_identifier`.
- Move a helper only when all engine copies match apart from docstrings. Keep engine-specific variants, such as Spanner `_row_to_entry`, in their modules.
- Delete each moved private copy and update call sites.
- Leave the two identical `release` methods alone; chapter non-goals explain why.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Headers from JSON bytes | `b'{"a":"1"}'` | `{"a": "1"}` |
| Headers None | `None` | `{}` |
| Schema-qualified table | `"app.jobs"` | `("app", "jobs")` |
| Invalid identifier | `"a;b"` | Same error as before |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_spanner_queue_and_cdc.py src/py/tests/unit/db/test_oracle_context_notify_and_queues.py src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/driver/_queue_rows.py src/py/vertebra/db/adapters/postgres/queue.py src/py/vertebra/db/adapters/oracle/queue.py src/py/vertebra/db/adapters/spanner/queue.py && uv run --no-sync ruff format --check src/py/vertebra/db/driver/_queue_rows.py src/py/vertebra/db/adapters/postgres/queue.py src/py/vertebra/db/adapters/oracle/queue.py src/py/vertebra/db/adapters/spanner/queue.py && uv run --no-sync mypy src/py/vertebra/db/driver/_queue_rows.py src/py/vertebra/db/adapters/postgres/queue.py src/py/vertebra/db/adapters/oracle/queue.py src/py/vertebra/db/adapters/spanner/queue.py
```

## Acceptance Criteria

- `git grep -n 'def _parse_headers' src/py/vertebra/db/adapters` is empty.
- Listed tests pass unchanged.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
