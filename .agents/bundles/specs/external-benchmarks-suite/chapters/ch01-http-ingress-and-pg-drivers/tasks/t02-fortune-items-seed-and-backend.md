---
type: Task
id: "ch01:t02"
chapter_id: ch01-http-ingress-and-pg-drivers
title: "Add benchmark models, XSS fortunes HTML renderer, and fortune/items seeders"
description: "Add HelloMessage, FortuneRow, AsyncDbItem, encode_json_hello, render_fortunes_html, fortune/items seeding, and DataBackend/WorldDriver contract extensions."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: []
read_set:
  - "tools/benchmarks/apps/_data_backend.py:1-566"
  - "tools/benchmarks/apps/db/core.py:1-265"
  - "tools/benchmarks/apps/db/seed.py:1-110"
files:
  - tools/benchmarks/apps/_data_backend.py
  - tools/benchmarks/apps/db/core.py
  - tools/benchmarks/apps/db/seed.py
tests: []
estimated_loc: 220
plan_revision: 3
plan_commit: 78303f46
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ch01-spec
    resource: "repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch01-http-ingress-and-pg-drivers/spec.md"
    title: "Chapter 01 concrete contracts"
  - id: data-backend
    resource: "repo:tools/benchmarks/apps/_data_backend.py::DataBackend"
    title: "Shared benchmark DataBackend"
  - id: db-seed
    resource: "repo:tools/benchmarks/apps/db/seed.py::seed_postgres_world_async"
    title: "SQLite and PostgreSQL benchmark table seeders"
tags:
  - benchmarks
  - python
  - postgres
---

# `ch01:t02` — Add benchmark models, XSS fortunes HTML renderer, and fortune/items seeders

## Objective & Scope Boundary

Extend `_data_backend.py`[^data-backend], `db/core.py`, and `db/seed.py`[^db-seed] with `HelloMessage`, `FortuneRow`, `AsyncDbItem`, `encode_json_hello()`, `render_fortunes_html()`, idempotent `fortune`/`items` seeders, and `WorldDriver` protocol methods defined in `ch01` spec[^ch01-spec].

## Bounded Read Manifest

- `tools/benchmarks/apps/_data_backend.py` — `DataBackendConfig`, `load_backend_config`, `DataBackend`.
- `tools/benchmarks/apps/db/core.py` — `WorldDriver`, `build_world_driver`, `mapping_to_world_row`, `tuple_to_world_row`.
- `tools/benchmarks/apps/db/seed.py` — `world_seed_rows`, `seed_sqlite_world_sync`, `seed_postgres_world_*`.

## Symbol & Signature Contracts

Reference `ch01-http-ingress-and-pg-drivers/spec.md`[^ch01-spec]:

- `_data_backend.py`: `HelloMessage`, `FortuneRow`, `AsyncDbItem`, `encode_json_hello()`, `render_fortunes_html(rows)`, `VALID_DB_ADAPTERS` (`"native"`, `"asyncpg"`, `"psycopg"`, `"sqlspec"`, `"advanced_alchemy"`, `"stdlib"`), `DataBackendConfig.server_header` (`VTB_BENCH_SERVER_HEADER`), and `DataBackend` `get_fortunes*` / `query_items*` methods.
- `db/seed.py`: `fortune_seed_rows(count: int = 12)`, `item_seed_rows(count: int = 100)`, `_PG_CREATE_FORTUNE_SQL`, `_PG_SEED_FORTUNE_SQL`, `_PG_CREATE_ITEMS_SQL`, `_PG_SEED_ITEMS_SQL`, plus SQLite/Postgres helpers seeding `world`, `fortune`, and `items` under the existing advisory lock.
- `db/core.py`: `WorldDriver` adds `fetch_fortunes_sync`, `fetch_fortunes_async`, `query_items_sync`, `query_items_async`; `build_world_driver` routes `"asyncpg"` -> `AsyncpgWorldDriver` and `"psycopg"` -> `PsycopgAsyncWorldDriver` (implemented in `ch01:t03`).

## Edge Cases & Error Semantics

- `render_fortunes_html` escapes `<`, `>`, `&`, `"`, and `'` via `html.escape(msg, quote=True)` and sorts after appending `"Additional fortune added at request time."`.
- `query_items*` clamps `limit` to `[1, 100]` and defaults `min_price`/`max_price` when `None` or inverted (`min_price > max_price` returns `[]`).
- `DataBackend` memory backend provides deterministic in-memory `fortune` (12 rows) and `items` (100 rows) datasets so offline unit tests and memory targets run without SQLite or Postgres.

## Public-Seam Test Blueprint

Covered in `ch01:t04` (`test_external_bench_drivers.py`): dynamic JSON encoding, XSS escaping on canonical `<script>` fortune payload, `items` filtering bounds, and SQLite seeding idempotency.

## Verification

```bash
uv run --no-sync ruff check tools/benchmarks/apps/_data_backend.py tools/benchmarks/apps/db/core.py tools/benchmarks/apps/db/seed.py && uv run --no-sync mypy tools/benchmarks/apps/_data_backend.py tools/benchmarks/apps/db/core.py tools/benchmarks/apps/db/seed.py
```

## Acceptance Criteria

- `ruff check` and `mypy` pass with zero errors on all three edited modules.
- Memory backend returns 13 sorted rows in `render_fortunes_html` (12 seeded + 1 runtime fortune) with XSS payloads escaped.

## Notes & Discoveries

Keep `JSON_HELLO_PAYLOAD` exported in `_data_backend.py` for existing internal tests while routing `/json` compliance through `encode_json_hello()`.

[^ch01-spec]: repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch01-http-ingress-and-pg-drivers/spec.md
[^data-backend]: repo:tools/benchmarks/apps/_data_backend.py::DataBackend
[^db-seed]: repo:tools/benchmarks/apps/db/seed.py::seed_postgres_world_async
