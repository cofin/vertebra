---
type: Task
id: "ch04-db-adapters:t12"
chapter_id: ch04-db-adapters
title: "Shared GCP row hydration, embedding, and tool helpers"
description: "Move hydrate_query_rows, embedding _select/_extract_vector, and tool _leading_verb copies from bigquery and spanner into db/driver/_gcp.py."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/bigquery/core.py::BigQueryCore.hydrate_query_rows"
  - "src/py/vertebra/db/adapters/spanner/core.py::SpannerCore.hydrate_query_rows"
  - "src/py/vertebra/db/adapters/bigquery/embeddings.py::BigQueryEmbeddingPushdown"
  - "src/py/vertebra/db/adapters/spanner/embeddings.py::SpannerEmbeddingPushdown"
  - "src/py/vertebra/db/adapters/bigquery/tools.py::BigQueryToolProvider"
  - "src/py/vertebra/db/adapters/spanner/tools.py::SpannerToolProvider"
files:
  - src/py/vertebra/db/driver/_gcp.py
  - src/py/vertebra/db/adapters/bigquery/core.py
  - src/py/vertebra/db/adapters/spanner/core.py
  - src/py/vertebra/db/adapters/bigquery/embeddings.py
  - src/py/vertebra/db/adapters/spanner/embeddings.py
  - src/py/vertebra/db/adapters/bigquery/tools.py
  - src/py/vertebra/db/adapters/spanner/tools.py
tests:
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_spanner.py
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
last_verified_commit: b7e52049
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: b7e52049
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - bigquery
  - spanner
  - deduplication
---

# Shared GCP row hydration, embedding, and tool helpers

## Objective & Scope Boundary

Keep one copy of each helper shared by BigQuery and Spanner in `db/driver/_gcp.py`. Class `equivalent`. The swallow-and-retry in `hydrate_query_rows` moves as is; `t37` owns that behavior. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- Both `hydrate_query_rows` bodies.
- `_select` and `_extract_vector` in both embedding pushdown classes.
- `_leading_verb` in both tool providers.

## Contracts & Edge Cases

- `_gcp.py` exports `hydrate_query_rows`, `select_rows`, `extract_vector`, and `leading_verb` in `__all__`.
- `BigQueryCore.hydrate_query_rows` and `SpannerCore.hydrate_query_rows` stay public static methods that call the shared function.
- Pushdown and tool classes call the shared functions; their private wrappers are deleted.
- `select_rows` keeps the current `asyncio.to_thread` path for sync drivers.
- Rename `_resolve_driver` only if the bodies are identical apart from the cast string; otherwise leave both.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Dict rows | `schema_type=None` | List of dicts |
| Struct rows | msgspec Struct schema | Same instances as before |
| Multi-statement SQL | `"select 1; drop t"` | `ToolPolicyError` with the same text |
| Bad vector cell | row missing embedding | Same error as before |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_bigquery.py src/py/tests/unit/db/test_spanner.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/driver/_gcp.py src/py/vertebra/db/adapters/bigquery src/py/vertebra/db/adapters/spanner/core.py src/py/vertebra/db/adapters/spanner/embeddings.py src/py/vertebra/db/adapters/spanner/tools.py && uv run --no-sync ruff format --check src/py/vertebra/db/driver/_gcp.py src/py/vertebra/db/adapters/bigquery src/py/vertebra/db/adapters/spanner/core.py src/py/vertebra/db/adapters/spanner/embeddings.py src/py/vertebra/db/adapters/spanner/tools.py && uv run --no-sync mypy src/py/vertebra/db/driver/_gcp.py src/py/vertebra/db/adapters/bigquery src/py/vertebra/db/adapters/spanner/core.py src/py/vertebra/db/adapters/spanner/embeddings.py src/py/vertebra/db/adapters/spanner/tools.py
```

## Acceptance Criteria

- Each helper body exists once under `db/adapters/`.
- Listed tests pass unchanged.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
