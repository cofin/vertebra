---
type: Task
id: "ch01:t04"
chapter_id: ch01-http-ingress-and-pg-drivers
title: "Add offline unit tests for fortune/items drivers, SQLSpec SHM proxy, XSS HTML, and Postgres adapters"
description: "Create test_external_bench_drivers.py verifying SQLite/memory fortune and 9-column items queries, XSS HTML escaping, DSN sanitization, fake-pool AsyncpgWorldDriver/PsycopgAsyncWorldDriver, and SQLSpec ProxyAsyncConfig SHM wrapping."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch01:t02"
  - "ch01:t03"
  - "ch01:t05"
read_set:
  - "tools/benchmarks/apps/_data_backend.py:1-200"
  - "tools/benchmarks/apps/db/core.py:210-265"
  - "tools/benchmarks/apps/db/postgres.py:1-120"
  - "tools/benchmarks/apps/_db_orm_drivers.py:115-280"
  - "src/py/tests/unit/tools/test_data_apps_native.py:1-90"
files: []
tests:
  - src/py/tests/unit/tools/test_external_bench_drivers.py
estimated_loc: 240
plan_revision: 4
plan_commit: 5a018240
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
  - sqlspec
---

# `ch01:t04` — Add offline unit tests for fortune/items drivers, SQLSpec SHM proxy, XSS HTML, and Postgres adapters

## Objective & Scope Boundary

Add offline parameterized unit tests in `test_external_bench_drivers.py` covering `ch01:t02`, `ch01:t03`, and `ch01:t05` contracts[^ch01-spec] without requiring Docker or a live PostgreSQL server, mirroring conventions in `test_data_apps_native.py`[^native-tests].

## Bounded Read Manifest

- `tools/benchmarks/apps/_data_backend.py` — `encode_json_hello`, `render_fortunes_html`, `DataBackend`.
- `tools/benchmarks/apps/db/core.py` — `build_world_driver`, `strip_shm_broker_dsn`.
- `tools/benchmarks/apps/db/postgres.py` — `AsyncpgWorldDriver`, `PsycopgAsyncWorldDriver`.
- `tools/benchmarks/apps/_db_orm_drivers.py` — `SQLSpecWorldDriver`, `AdvancedAlchemyWorldDriver`.
- `src/py/tests/unit/tools/test_data_apps_native.py` — Existing fixture and import conventions.

## Contracts & Edge Cases

- Verify `encode_json_hello()` emits `{"message":"Hello, World!"}` dynamically per call.
- Verify `render_fortunes_html()` appends `"Additional fortune added at request time."`, sorts ordinally, and escapes `<script>alert("This should not be displayed")</script>` to `&lt;script&gt;...`.
- Verify `fortune_seed_rows(12)` and `fortune_seed_rows(200)` lengths and special characters, plus `strip_shm_broker_dsn()` across single-param, multi-param, and absent-param DSNs.
- Verify `SQLiteWorldDriver`, `Sqlite3WorldDriver`, `SQLSpecWorldDriver`, and `AdvancedAlchemyWorldDriver` against a temporary SQLite file seed and query `fortune` (12 rows) and 9-column `items` (`tags` decoded to `list[str]`, nested `rating.score`/`rating.count`, price range, `[1, 50]` limit clamping).
- Verify `build_world_driver` routes `"asyncpg"` -> `AsyncpgWorldDriver` and `"psycopg"` -> `PsycopgAsyncWorldDriver` via monkeypatched fake pools, and verify missing-driver error messages. Verify `load_backend_config` and `DataBackend` accept `"upstream_asyncpg"` and `"upstream_psycopg"` in `VALID_DB_ADAPTER_FLAVORS`, and verify `SQLSpecWorldDriver` wraps both in `ProxyAsyncConfig` under `broker_mode="shm_broker"` without `shm_broker=true` on the DSN while awaiting async teardown in `aclose()`.

## Test Matrix

- `test_encode_json_hello_and_render_fortunes_xss_escaping`
- `test_strip_shm_broker_dsn_cases` (`@pytest.mark.parametrize`)
- `test_sqlite_native_stdlib_and_orm_fortunes_and_items` (`@pytest.mark.parametrize`)
- `test_build_world_driver_asyncpg_and_psycopg_with_fake_pools`
- `test_sqlspec_world_driver_shm_proxy_asyncpg_and_psycopg` (`@pytest.mark.parametrize`)
- `test_missing_optional_postgres_driver_error_hint`

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/tools/test_external_bench_drivers.py src/py/tests/unit/tools/test_data_apps_native.py -q --tb=short
```

## Acceptance Criteria

- All tests in `test_external_bench_drivers.py` pass offline with zero skips and zero network dependencies.
- `ruff check` and `mypy` pass cleanly on `test_external_bench_drivers.py`.
