---
type: Spec
kind: Spec
parent_prd: null
parent_flow: external-benchmarks-suite
chapter_id: ch02-benchmark-endpoints-and-matrix
title: "Chapter 02: Compliant Benchmark Endpoints & PostgreSQL SHM Ablation Matrix"
description: "Update native, ASGI, RSGI, WSGI, and framework benchmark apps to serialize /json dynamically per request, serve /plaintext, /fortunes, and /async-db returning {items, count}, emit optional Server headers, and add 5 SHM PostgreSQL ablation targets (ports 8171-8175) and pg-ablation CLI presets."
status: stable
state: planned
planning_status: complete
depends_on_chapters:
  - ch01-http-ingress-and-pg-drivers
replan_trigger: null
current_task: "ch02:t01"
planning_quality: standard
planning_degraded_reason: null
plan_revision: 4
plan_commit: 5a018240
state_revision: 1
last_verified_checkpoint: null
last_reviewed_commit: null
created_at: "2026-12-13T15:50:00Z"
generated:
  by: black-belt/0.3
  at: "2026-12-13T22:25:00Z"
verified:
  - by: agent:bb-code-reviewer
    at: "2026-12-13T22:45:00Z"
    commit: 5a018240
tags:
  - benchmarks
  - endpoints
  - postgres
  - sqlspec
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
  - id: app-frameworks
    resource: repo:tools/benchmarks/apps/data_frameworks.py::SUPPORTED_FRAMEWORK_BASELINES
    title: "Framework baseline benchmark applications"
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

# Chapter 02: Compliant Benchmark Endpoints & PostgreSQL SHM Ablation Matrix

<!-- truth: start -->
- `data_native.py`, `data_asgi.py`, `data_rsgi.py`, `data_wsgi.py`, and `data_frameworks.py` call `encode_json_hello()` dynamically per request on `/json` (never returning pre-encoded bytes).
- `data_native.py`, `data_asgi.py`, `data_rsgi.py`, and `data_wsgi.py` expose `/plaintext`, `/fortunes`, and `/async-db?min=&max=&limit=` returning `{"items": [...], "count": N}` (accepting `min`/`max` primary params with `min_price`/`max_price` fallback, `limit` clamped `[1, 50]`), plus optional `("server", ...)` when `backend.config.server_header` is set.
- `scenarios.py` adds `"fortunes"` (`/fortunes`) and `"async_db"` (`/async-db?min=10&max=50&limit=50`) plus `FORTUNE_SCENARIOS`, `HTTP_ARENA_DB_SCENARIOS`, and `TFB_FULL_SCENARIOS`.
- `targets.py` adds 5 four-worker `Topology.SHM` PostgreSQL ablation targets on ports `8171`–`8175` (40-connection budget) covering raw `asyncpg`/`psycopg`, upstream SQLSpec `AsyncpgConfig`, and SQLSpec `ProxyAsyncConfig` SHM broker (`asyncpg` and `psycopg`), skipping `?shm_broker=true` DSN rewriting for upstream proxy targets.
- `PG_ABLATION_TARGETS` combines the 5 new targets with existing SHM native/ORM and Granian baselines, and `cli.py` exposes `"pg-ablation"` plus the new scenario presets.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Chapter 02 delivers `R4` and `R5` from the root spec[^root-spec] on top of Chapter 01's `DataBackend`, `WorldDriver`, and SQLSpec SHM proxy extensions.

## 2. Requirements, Concrete Contracts & Architecture

### Concrete Contracts

- **Data, Gateway & Framework Apps (`data_native.py`, `data_asgi.py`, `data_rsgi.py`, `data_wsgi.py`, `data_frameworks.py`)**[^app-native][^app-asgi][^app-rsgi][^app-wsgi][^app-frameworks]:
  - `GET /json` returns `200`, `application/json`, body `encode_json_hello()` across all five modules (including `data_frameworks.py` so comparator baselines do not return static bytes).
  - `GET /plaintext` returns `200`, `text/plain`, body `b"Hello, World!"` on `data_native.py`, `data_asgi.py`, `data_rsgi.py`, and `data_wsgi.py`.
  - `GET /fortunes` returns `200`, `text/html; charset=utf-8`, body `render_fortunes_html(await resolved_backend.get_fortunes())` (sync `get_fortunes_sync()` in WSGI).
  - `GET /async-db` accepts optional `min` / `max` (falling back to `min_price` / `max_price` if provided; defaults `0` and `10000`) and `limit` (clamped `[1, 50]`, default `50`) as `str | None = None` parameters on `data_native.py` so non-integer query strings fall back cleanly without HTTP 400 validation errors, returning `200`, `application/json`, `encode_json_bytes(AsyncDbResponse(items=items, count=len(items)))`.
  - Optional `Server` header: when `resolved_backend.config.server_header` is non-empty, emit `(b"server", ...)` / `("server", ...)` on responses.
- **Scenarios, SHM Ablation Targets & CLI (`scenarios.py`, `targets.py`, `cli.py`)**[^scenarios][^targets][^cli]:
  - `SCENARIOS["fortunes"] = Scenario(path="/fortunes", description="TechEmpower / HttpArena Fortunes HTML template")`.
  - `SCENARIOS["async_db"] = Scenario(path="/async-db?min=10&max=50&limit=50", description="HttpArena pooled async PostgreSQL items query")`.
  - Scenario presets:
    - `FORTUNE_SCENARIOS = ["fortunes"]`
    - `HTTP_ARENA_DB_SCENARIOS = ["json", "async_db", "fortunes"]`
    - `TFB_FULL_SCENARIOS = ["plaintext", "json", "db", "queries_1", "queries_5", "queries_10", "queries_20", "fortunes", "updates_5", "updates_20", "cached_queries_10", "cached_queries_100"]`
  - `_shm_broker_env` gains `append_dsn_param: bool = True` so native Rust broker targets keep `?shm_broker=true` while SQLSpec `ProxyAsyncConfig` targets over `asyncpg`/`psycopg` set `append_dsn_param=False` (keeping `VTB_BENCH_BROKER_MODE=shm_broker` and `BrokerHostHook` descriptors while supplying a clean DSN).
  - `ALL_TARGETS` additions (`category="pg-ablation"`, 4 workers, `Topology.SHM`, 40-connection total budget, ports `8171`–`8175`):
    1. `vtb-data-shm-asyncpg-4w` (`8171`, `_DATA_NATIVE`, `broker=False`, `adapter="asyncpg"`, `extra_env={"VTB_BENCH_DB_ADAPTER": "asyncpg", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream"}`)
    2. `vtb-data-shm-psycopg-4w` (`8172`, `_DATA_NATIVE`, `broker=False`, `adapter="psycopg"`, `extra_env={"VTB_BENCH_DB_ADAPTER": "psycopg", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream"}`)
    3. `vtb-data-sqlspec-asyncpg-4w` (`8173`, `_DATA_NATIVE`, `broker=False`, `adapter="sqlspec-upstream"`, `extra_env={"VTB_BENCH_DB_ADAPTER": "sqlspec", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream_asyncpg"}`)
    4. `vtb-data-sqlspec-asyncpg-shm-broker-4w` (`8174`, `_DATA_NATIVE`, `broker=True`, `append_dsn_param=False`, `adapter="sqlspec-asyncpg-shm"`, `extra_env={"VTB_BENCH_DB_ADAPTER": "sqlspec", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream_asyncpg"}`)
    5. `vtb-data-sqlspec-psycopg-shm-broker-4w` (`8175`, `_DATA_NATIVE`, `broker=True`, `append_dsn_param=False`, `adapter="sqlspec-psycopg-shm"`, `extra_env={"VTB_BENCH_DB_ADAPTER": "sqlspec", "VTB_BENCH_DB_ADAPTER_FLAVOR": "upstream_psycopg"}`)
  - `PG_ABLATION_TARGETS` exports the curated comparison list combining existing SHM native/ORM targets (`vtb-data-shm-native-4w`, `vtb-data-shm-native-4w-broker`, `vtb-data-sqlspec-native-4w`, `vtb-data-sqlspec-shm-4w-broker`, `vtb-data-aa-native-4w`, `vtb-data-aa-shm-4w-broker`), the 5 new targets (`8171`–`8175`), and existing `granian-asgi-data-{stdlib,sqlspec,aa}` (`8164`–`8166`).
  - `cli.py` wires `"pg-ablation"` in `_resolve_targets` and `"fortunes"`, `"async_db"`, `"http_arena_db"`, `"tfb_full"` in `_resolve_scenarios`.

### Non-Goals / Out-of-Scope

- Do not alter existing target ports `8000`–`8170` asserted by `ORIGINAL_TARGET_PORTS` or `FRAMEWORK_TARGETS` assertions in `test_matrix_targets_and_scenarios.py`.
- External Dockerfiles and submission manifests live in Chapter 03.

### Failure Modes & Invariants

- Non-integer `min`, `max`, or `limit` query params on `/async-db` fall back safely to defaults (`0`, `10000`, `50`) without raising HTTP 500.
- `vtb-data-sqlspec-asyncpg-shm-broker-4w` and `vtb-data-sqlspec-psycopg-shm-broker-4w` carry `broker_mode="shm_broker"` (so `BrokerHostHook` starts the SHM lease host) while keeping `VTB_BENCH_DB_DSN` free of `?shm_broker=true`.
- Every port in `ALL_TARGETS` remains unique.

## 3. Documentation & OKF Knowledge Plan

Matrix presets and targets are documented in Chapter 04 (`ch04:t01`, `ch04:t02`).

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Files / Tests |
| --- | --- | --- |
| `R4` Dynamic `/json`, `/plaintext`, `/fortunes`, `/async-db` | `ch02:t01` | `data_native.py`, `data_asgi.py`, `data_rsgi.py`, `data_wsgi.py`, `data_frameworks.py` |
| `R5` Ablation scenarios, 5 SHM targets (`8171`–`8175`), `cli.py` | `ch02:t02` | `scenarios.py`, `targets.py`, `cli.py` |
| `R4` + `R5` App & matrix regression tests | `ch02:t03` | `test_data_apps_native.py`, `test_data_apps_gateways.py`, `test_data_apps_frameworks.py`, `test_matrix_targets_and_scenarios.py`, `test_cli_matrix_filters.py` |

## 5. Implementation Plan

- [ ] `ch02:t01` — Update native, ASGI, RSGI, WSGI, and framework data apps for dynamic `/json`, `/plaintext`, `/fortunes`, and `/async-db` (tasks/t01-native-and-gateway-apps-compliance.md)
- [ ] `ch02:t02` — Add `fortunes`/`async_db` scenarios, 5 SHM Postgres ablation targets (`8171`–`8175`), and `cli.py` presets (tasks/t02-scenarios-and-ablation-targets.md)
- [ ] `ch02:t03` — Update native, gateway, matrix, and CLI unit tests for new routes, presets, and port uniqueness (tasks/t03-ch02-apps-and-matrix-tests.md)

### Chapter Recovery Checkpoint (`< 60s`)

```bash
uv run --no-sync pytest src/py/tests/unit/tools/test_data_apps_native.py src/py/tests/unit/tools/test_data_apps_gateways.py src/py/tests/unit/tools/test_data_apps_frameworks.py src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py src/py/tests/unit/tools/test_cli_matrix_filters.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

Chapter 02 is `state: planned`; `ch02:t01` and `ch02:t02` edit separate files and run in parallel once Chapter 01 finishes, followed by `ch02:t03`.
