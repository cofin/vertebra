---
type: Task
id: "ch04-db-adapters:t09"
chapter_id: ch04-db-adapters
title: "Move Postgres DSN parsers to postgres/_dsn.py"
description: "Pure move of the DSN and conninfo parsers and their private helpers out of postgres/options.py into postgres/_dsn.py."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch04-db-adapters:t08"
read_set:
  - src/py/vertebra/db/adapters/postgres/options.py
files:
  - src/py/vertebra/db/adapters/postgres/_dsn.py
  - src/py/vertebra/db/adapters/postgres/options.py
tests:
  - src/py/tests/unit/db/test_postgres_options_and_binds.py
estimated_loc: 420
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: f33b4366
last_reviewed_commit: 5f5ca22b
verification_evidence: "55 options/binds tests passed; 10 DSN symbols moved verbatim to postgres/_dsn.py (327 LOC). Keep reason: postgres/options.py stands at 1,127 LOC due to t08 staged option structs/helpers while honoring the pure-move boundary."
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: f33b4366
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - postgres
  - file-split
---

# Move Postgres DSN parsers to `postgres/_dsn.py`

## Objective & Scope Boundary

Move DSN parsing out of `postgres/options.py` without changing any body. Class `equivalent`; pure move. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- `postgres/options.py` top to bottom.

## Contracts & Edge Cases

- Move `ParsedPostgresDsn`, `parse_query_pairs_strict`, `parse_libpq_conninfo`, `parse_postgres_dsn`, `_unquote_strict`, `_split_authority_hosts`, `_normalize_unix_socket_path`, `_parse_int`, `_parse_float`, and `_parse_bool` to `postgres/_dsn.py`.
- `postgres/options.py` imports the public names and keeps them in its `__all__`, so `from vertebra.db.adapters.postgres.options import parse_postgres_dsn` still works.
- Helpers used by both modules live in `_dsn.py`; `options.py` imports them.
- No body changes in this task.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Public import path | `from vertebra.db.adapters.postgres.options import ParsedPostgresDsn` | Imports |
| Parser behavior | existing parser tests | Pass unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_options_and_binds.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres/_dsn.py src/py/vertebra/db/adapters/postgres/options.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/postgres/_dsn.py src/py/vertebra/db/adapters/postgres/options.py && uv run --no-sync mypy src/py/vertebra/db/adapters/postgres/_dsn.py src/py/vertebra/db/adapters/postgres/options.py
```

## Acceptance Criteria

- `postgres/options.py` is below 800 lines.
- `git diff -M --stat` shows a move with no body edits.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
