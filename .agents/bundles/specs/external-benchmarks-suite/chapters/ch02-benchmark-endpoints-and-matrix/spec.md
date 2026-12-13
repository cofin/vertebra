---
type: Spec
kind: Spec
parent_prd: null
parent_flow: external-benchmarks-suite
chapter_id: ch02-benchmark-endpoints-and-matrix
title: "Chapter 02: Compliant Benchmark Endpoints & 2D PostgreSQL Ablation Matrix"
description: "Update native, ASGI, RSGI, and WSGI benchmark apps to serialize /json dynamically per request, serve /plaintext, /fortunes, and /async-db, optionally emit Server headers, and add 2D PostgreSQL ablation targets (ports 8171-8178) and presets in scenarios.py, targets.py, and cli.py."
status: stable
state: planned
planning_status: complete
depends_on_chapters:
  - ch01-http-ingress-and-pg-drivers
replan_trigger: null
current_task: "ch02:t01"
planning_quality: standard
planning_degraded_reason: null
plan_revision: 3
plan_commit: 78303f46
state_revision: 1
last_verified_checkpoint: null
last_reviewed_commit: null
created_at: "2026-12-13T15:50:00Z"
generated:
  by: flow/0.26.0
  at: "2026-12-13T15:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-13T16:12:00Z"
    commit: 78303f46
tags:
  - benchmarks
  - endpoints
  - postgres
  - matrix
sources:
  - id: root-spec
    resource: repo:.agents/bundles/specs/external-benchmarks-suite/spec.md
    title: "Root specification for external-benchmarks-suite"
  - id: app-native
    resource: repo:tools/benchmarks/apps/data_native.py::create_native_data_app
    title: "Vertebra native data benchmark application"
  - id: app-asgi
    resource: repo:tools/benchmarks/apps/data_asgi.py::create_asgi_data_app
    title: "ASGI 3.0 data benchmark application"
  - id: app-rsgi
    resource: repo:tools/benchmarks/apps/data_rsgi.py::create_rsgi_data_app
    title: "RSGI v1.6 data benchmark application"
  - id: app-wsgi
    resource: repo:tools/benchmarks/apps/data_wsgi.py::create_wsgi_data_app
    title: "WSGI data benchmark application"
  - id: scenarios
    resource: repo:tools/benchmarks/scenarios.py::SCENARIOS
    title: "Benchmark scenario catalog"
  - id: targets
    resource: repo:tools/benchmarks/targets.py::ALL_TARGETS
    title: "Benchmark target registry"
  - id: cli
    resource: repo:tools/benchmarks/cli.py::run
    title: "Benchmark matrix CLI"
---

# Chapter 02: Compliant Benchmark Endpoints & 2D PostgreSQL Ablation Matrix

<!-- truth: start -->
- `data_native.py`, `data_asgi.py`, `data_rsgi.py`, and `data_wsgi.py` call `encode_json_hello()` dynamically per request on `/json` (never returning pre-encoded bytes), and expose `/plaintext`, `/fortunes`, and `/async-db`.
- When `backend.config.server_header` is non-empty, gateway apps emit `("server", ...)` so non-Vertebra baselines (Granian/Uvicorn) can satisfy TFB header rules too.
- `scenarios.py` adds `"fortunes"` (`/fortunes`) and `"async_db"` (`/async-db`) plus `FORTUNE_SCENARIOS`, `HTTP_ARENA_DB_SCENARIOS`, and `TFB_FULL_SCENARIOS`.
- `targets.py` adds 8 PostgreSQL ablation targets on unused ports `8171`–`8178` (`PG_ABLATION_TARGETS`), isolating `asyncpg`, `psycopg`, `SQLSpec` upstream/vertebra, and `Advanced Alchemy` upstream/vertebra across native, ASGI, and RSGI.
- `cli.py` adds `"pg-ablation"` target preset and `"fortunes"`, `"async_db"`, `"http_arena_db"`, `"tfb_full"` scenario presets.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Chapter 02 delivers `R4` and `R5` from the root spec[^root-spec] on top of Chapter 01's `DataBackend` and `WorldDriver` extensions.

## 2. Requirements, Concrete Contracts & Architecture

### Concrete Contracts

- **Data Apps (`data_native.py`, `data_asgi.py`, `data_rsgi.py`, `data_wsgi.py`)**[^app-native][^app-asgi][^app-rsgi][^app-wsgi]:
  - `GET /json` returns `200`, `application/json`, body `encode_json_hello()`.
  - `GET /plaintext` returns `200`, `text/plain`, body `b"Hello, World!"`.
  - `GET /fortunes` returns `200`, `text/html; charset=utf-8`, body `render_fortunes_html(await resolved_backend.get_fortunes())` (sync `get_fortunes_sync()` in WSGI).
  - `GET /async-db` (`data_native.py` signature `async def async_db_endpoint(min_price: str | None = None, max_price: str | None = None, limit: str | None = None) -> Response:` matching `queries_endpoint` so non-integer query strings never trigger HTTP 400 `ParamValidationError`) parses optional `min_price` (default `0`), `max_price` (default `10000`), and `limit` (clamped `[1, 100]`, default `20`) and returns `200`, `application/json`, `encode_json_bytes(items)`.
  - Optional `Server` header: when `resolved_backend.config.server_header` is non-empty, append `(b"server", ...)` / `("server", ...)` to response headers.
- **Scenarios & Targets (`scenarios.py`, `targets.py`, `cli.py`)**[^scenarios][^targets][^cli]:
  - `SCENARIOS["fortunes"] = Scenario(path="/fortunes", description="TechEmpower / HttpArena Fortunes HTML template")`
  - `SCENARIOS["async_db"] = Scenario(path="/async-db?min_price=10&max_price=500&limit=20", description="HttpArena pooled async PostgreSQL items query")`
  - Scenario presets:
    - `FORTUNE_SCENARIOS = ["fortunes"]`
    - `HTTP_ARENA_DB_SCENARIOS = ["json", "async_db", "fortunes"]`
    - `TFB_FULL_SCENARIOS = ["plaintext", "json", "db", "queries_1", "queries_5", "queries_10", "queries_20", "fortunes", "updates_5", "updates_20", "cached_queries_10", "cached_queries_100"]`
  - `ALL_TARGETS` additions (`category="pg-ablation"`, `PG_ABLATION_TARGETS` exported):
    - `vtb-data-asyncpg-4w` (`8171`, `_DATA_NATIVE`, `embedded`, `native`, `adapter="asyncpg"`, `extra_env={"VTB_BENCH_DB_ADAPTER": "asyncpg", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream"}`)
    - `vtb-data-psycopg-4w` (`8172`, `_DATA_NATIVE`, `embedded`, `native`, `adapter="psycopg"`, `extra_env={"VTB_BENCH_DB_ADAPTER": "psycopg", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream"}`)
    - `vtb-data-asgi-asyncpg-4w` (`8173`, `_DATA_ASGI`, `embedded`, `asgi`, `adapter="asyncpg"`, `extra_env={"VTB_BENCH_DB_ADAPTER": "asyncpg", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream"}`)
    - `vtb-data-rsgi-asyncpg-4w` (`8174`, `_DATA_RSGI`, `embedded`, `rsgi`, `adapter="asyncpg"`, `extra_env={"VTB_BENCH_DB_ADAPTER": "asyncpg", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream"}`)
    - `vtb-data-sqlspec-upstream-4w` (`8175`, `_DATA_NATIVE`, `embedded`, `native`, `adapter="sqlspec-upstream"`, `extra_env={"VTB_BENCH_DB_ADAPTER": "sqlspec", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream"}`)
    - `vtb-data-aa-upstream-4w` (`8176`, `_DATA_NATIVE`, `embedded`, `native`, `adapter="advanced_alchemy-vanilla"`, `extra_env={"VTB_BENCH_DB_ADAPTER": "advanced_alchemy", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream"}`)
    - `vtb-data-shm-asyncpg-4w` (`8177`, `_DATA_NATIVE`, `shm`, `native`, `adapter="asyncpg"`, `broker=False`, `extra_env={"VTB_BENCH_DB_ADAPTER": "asyncpg", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream"}`)
    - `vtb-data-shm-psycopg-4w` (`8178`, `_DATA_NATIVE`, `shm`, `native`, `adapter="psycopg"`, `broker=False`, `extra_env={"VTB_BENCH_DB_ADAPTER": "psycopg", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream"}`)
  - Verify zero port collisions across `ALL_TARGETS` (existing `8000`–`8170` untouched).

### Non-Goals / Out-of-Scope

- Do not alter existing target ports `8000`–`8170` asserted by `ORIGINAL_TARGET_PORTS` in `test_matrix_targets_and_scenarios.py`.
- External Dockerfiles and submission manifests live in Chapter 03.

### Failure Modes & Invariants

- Non-integer `min_price`, `max_price`, or `limit` query params on `/async-db` fall back safely to defaults (`0`, `10000`, `20`) without raising HTTP 500.
- `PG_ABLATION_TARGETS` keeps `VTB_BENCH_BROKER_MODE=per_worker` for `asyncpg`/`psycopg` targets because SHM connection brokering is exclusive to `vertebra-postgres`.

## 3. Documentation & OKF Knowledge Plan

Matrix presets and targets are documented in Chapter 04 (`ch04:t01`, `ch04:t02`).

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Files / Tests |
| --- | --- | --- |
| `R4` Dynamic `/json`, `/plaintext`, `/fortunes`, `/async-db` | `ch02:t01` | `data_native.py`, `data_asgi.py`, `data_rsgi.py`, `data_wsgi.py` |
| `R5` Ablation scenarios, targets (`8171`–`8178`), `cli.py` | `ch02:t02` | `scenarios.py`, `targets.py`, `cli.py` |
| `R4` + `R5` App & matrix regression tests | `ch02:t03` | `test_data_apps_native.py`, `test_data_apps_gateways.py`, `test_matrix_targets_and_scenarios.py` |

## 5. Implementation Plan

- [ ] `ch02:t01` — Update native, ASGI, RSGI, and WSGI data apps for dynamic `/json`, `/plaintext`, `/fortunes`, and `/async-db` (tasks/t01-native-and-gateway-apps-compliance.md)
- [ ] `ch02:t02` — Add `fortunes`/`async_db` scenarios, `8171`–`8178` Postgres ablation targets, and `cli.py` presets (tasks/t02-scenarios-and-ablation-targets.md)
- [ ] `ch02:t03` — Update native, gateway, and matrix unit tests for new routes, presets, and port uniqueness (tasks/t03-ch02-apps-and-matrix-tests.md)

### Chapter Recovery Checkpoint (`< 60s`)

```bash
uv run --no-sync pytest src/py/tests/unit/tools/test_data_apps_native.py src/py/tests/unit/tools/test_data_apps_gateways.py src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py src/py/tests/unit/tools/test_cli_matrix_filters.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

Chapter 02 is `state: planned`; `ch02:t01` and `ch02:t02` edit disjoint files and run in parallel once Chapter 01 finishes, followed by `ch02:t03`.

[^root-spec]: `.agents/bundles/specs/external-benchmarks-suite/spec.md` — Root specification for `external-benchmarks-suite`.
[^app-native]: `tools/benchmarks/apps/data_native.py::create_native_data_app` — Vertebra native data benchmark application.
[^app-asgi]: `tools/benchmarks/apps/data_asgi.py::create_asgi_data_app` — ASGI 3.0 data benchmark application.
[^app-rsgi]: `tools/benchmarks/apps/data_rsgi.py::create_rsgi_data_app` — RSGI v1.6 data benchmark application.
[^app-wsgi]: `tools/benchmarks/apps/data_wsgi.py::create_wsgi_data_app` — WSGI data benchmark application.
[^scenarios]: `tools/benchmarks/scenarios.py::SCENARIOS` — Benchmark scenario catalog.
[^targets]: `tools/benchmarks/targets.py::ALL_TARGETS` — Benchmark target registry.
[^cli]: `tools/benchmarks/cli.py::run` — Benchmark matrix CLI.
