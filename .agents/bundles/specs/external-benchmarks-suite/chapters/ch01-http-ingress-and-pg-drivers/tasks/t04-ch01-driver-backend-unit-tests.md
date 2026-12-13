---
type: Task
id: "ch01:t04"
chapter_id: ch01-http-ingress-and-pg-drivers
title: "Add offline unit tests for fortune/items drivers, XSS HTML, and Postgres adapters"
description: "Create test_external_bench_drivers.py verifying SQLite/memory fortune and items queries, XSS HTML escaping, and fake-pool AsyncpgWorldDriver/PsycopgAsyncWorldDriver behavior."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch01:t02"
  - "ch01:t03"
read_set:
  - "tools/benchmarks/apps/_data_backend.py:1-200"
  - "tools/benchmarks/apps/db/core.py:235-265"
  - "tools/benchmarks/apps/db/postgres.py:1-120"
  - "src/py/tests/unit/tools/test_data_apps_native.py:1-90"
files: []
tests:
  - src/py/tests/unit/tools/test_external_bench_drivers.py
estimated_loc: 210
plan_revision: 3
plan_commit: 78303f46
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ch01-spec
    resource: "repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch01-http-ingress-and-pg-drivers/spec.md"
    title: "Chapter 01 concrete contracts"
  - id: native-tests
    resource: "repo:src/py/tests/unit/tools/test_data_apps_native.py"
    title: "Existing native benchmark app unit tests"
tags:
  - tests
  - benchmarks
  - postgres
---

# `ch01:t04` — Add offline unit tests for fortune/items drivers, XSS HTML, and Postgres adapters

## Objective & Scope Boundary

Add offline unit tests in `test_external_bench_drivers.py` covering `ch01:t02` and `ch01:t03` contracts[^ch01-spec] without requiring Docker or a live PostgreSQL server, mirroring conventions in `test_data_apps_native.py`[^native-tests].

## Bounded Read Manifest

- `tools/benchmarks/apps/_data_backend.py` — `encode_json_hello`, `render_fortunes_html`, `DataBackend`.
- `tools/benchmarks/apps/db/core.py` — `build_world_driver`.
- `tools/benchmarks/apps/db/postgres.py` — `AsyncpgWorldDriver`, `PsycopgAsyncWorldDriver`.
- `src/py/tests/unit/tools/test_data_apps_native.py` — Existing fixture/import conventions.

## Contracts & Edge Cases

- Verify `encode_json_hello()` emits `{"message":"Hello, World!"}` dynamically per call.
- Verify `render_fortunes_html()` appends `"Additional fortune added at request time."`, sorts lexicographically, and escapes `<script>alert("This should not be displayed")</script>` to `&lt;script&gt;...`.
- Verify `SQLiteWorldDriver`, `Sqlite3WorldDriver`, `SQLSpecWorldDriver`, and `AdvancedAlchemyWorldDriver` against a temporary SQLite file seed and query `fortune` (12 rows) and `items` (price range + limit clamping).
- Verify `build_world_driver` routes `"asyncpg"` -> `AsyncpgWorldDriver` and `"psycopg"` -> `PsycopgAsyncWorldDriver`, exercising async `fetch_fortunes_async`, `query_items_async`, and `update_worlds_async` via monkeypatched fake `asyncpg` and `psycopg_pool` modules, plus missing-driver error messages.

## Test Matrix

- `test_encode_json_hello_and_render_fortunes_xss_escaping`
- `test_sqlite_native_stdlib_and_orm_fortunes_and_items`
- `test_build_world_driver_asyncpg_and_psycopg_with_fake_pools`
- `test_missing_optional_postgres_driver_error_hint`

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/tools/test_external_bench_drivers.py src/py/tests/unit/tools/test_data_apps_native.py -q --tb=short
```

## Acceptance Criteria

- All tests in `test_external_bench_drivers.py` pass offline with zero skips when `sqlite3` is present and zero network dependencies.
- `ruff check` and `mypy` pass cleanly on `test_external_bench_drivers.py`.

[^ch01-spec]: repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch01-http-ingress-and-pg-drivers/spec.md
[^native-tests]: repo:src/py/tests/unit/tools/test_data_apps_native.py
