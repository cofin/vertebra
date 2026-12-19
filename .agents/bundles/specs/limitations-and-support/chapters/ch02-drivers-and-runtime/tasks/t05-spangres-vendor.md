---
type: Task
id: "t05"
chapter_id: ch02-drivers-and-runtime
title: "Measure Spangres syntax support separately"
description: "Measure Spangres syntax support separately."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: integration_acceptance
depends_on: ["t04"]
read_set: ["src/rs/vertebra-spanner/src/cursor.rs::classify_statement_uncached","src/py/tests/integration/db/test_gcp_cloud_db_live.py:410-445","src/py/tests/integration/db/test_gcp_cloud_db_live.py:1-35"]
files: ["src/rs/vertebra-spanner/src/cursor.rs"]
tests: ["src/py/tests/integration/db/test_gcp_cloud_db_live.py"]
estimated_loc: 65
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: spangres-vendor
    resource: "repo:src/rs/vertebra-spanner/src/cursor.rs::classify_statement_uncached"
    title: "Measure Spangres syntax support separately"
tags: [compatibility]
---
# Measure Spangres syntax support separately

## Objective & Scope Boundary

Measure Spangres syntax support separately.[^spangres-vendor] Preserve unrelated driver defaults.

## Bounded Read Manifest

- `src/rs/vertebra-spanner/src/cursor.rs::classify_statement_uncached`
- `src/py/tests/integration/db/test_gcp_cloud_db_live.py:410-445`
- `src/py/tests/integration/db/test_gcp_cloud_db_live.py:1-35`

## Contracts & Edge Cases

Leave the classifier unchanged. Add separate sync and async `spanner_lazy_begin` emulator cases under the live Spanner opt-in. Require the emulator host and an emulator database. Start with `lazy_begin=True`, issue the first read, and verify the transaction ID and subsequent commit or rollback. Also close a pending transaction before its first read. Report emulator skips separately from the hosted dialect results. Extend only live coverage with a recursive SELECT over values 1 and 2, one SEARCH and one CYCLE variant. Require an explicit spangres DSN and existing live opt-in. Skip absent targets. Record explicit unsupported syntax or feature responses as xfail with sanitized status. Fail on connection, permission or unexpected execution errors.

## Test Matrix

Check each successful query returns both ordered values. Report unsupported and skipped cases separately from routing results.

## Verification

```sh
uv run --no-sync pytest -q --tb=short -rxs -m 'live_gcp or live_cloud' src/py/tests/integration/db/test_gcp_cloud_db_live.py -k 'spangres or spanner_lazy_begin'
uv run --no-sync ruff check src/py/tests/integration/db/test_gcp_cloud_db_live.py
```

## Acceptance Criteria

- [ ] Check each successful query returns both ordered values.
- [ ] Run the listed checks and identify any skipped live cases.
