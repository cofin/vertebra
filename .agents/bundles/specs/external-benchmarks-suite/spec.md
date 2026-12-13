---
type: Spec
flow_id: external-benchmarks-suite
kind: Spec
parent_prd: null
title: "External Benchmarks Suite & PostgreSQL Driver Ablation Matrix"
description: "Single consolidated PR adding opt-in HTTP Server header and pipelining flush controls, full PostgreSQL driver/ORM benchmark parity (vertebra-postgres, asyncpg, psycopg, SQLSpec, Advanced Alchemy), compliant /fortunes and /async-db endpoints, PR-ready packages for HttpArena, The Benchmarker v2, and local archived TFB, plus Makefile targets and OKF sync."
status: stable
state: planned
planning_quality: standard
planning_degraded_reason: null
has_chapters: true
chapters:
  - ch01-http-ingress-and-pg-drivers
  - ch02-benchmark-endpoints-and-matrix
  - ch03-external-submission-packages
  - ch04-makefile-docs-and-okf-sync
current_chapter: ch01-http-ingress-and-pg-drivers
current_task: "ch01:t01"
plan_revision: 3
plan_commit: 78303f46
state_revision: 1
last_verified_checkpoint: null
last_reviewed_chapter: null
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
  - postgres
  - http-ingress
  - http-arena
  - techempower
  - okf-docs
sources:
  - id: research-tfb
    resource: repo:.agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md
    title: "Primary-Source Audit: TechEmpower Status, Requirements, and Active Alternatives"
  - id: http-config
    resource: repo:src/rs/vertebra-http/src/config/mod.rs::ServerConfig
    title: "Rust HTTP server configuration and env parsing"
  - id: http-server
    resource: repo:src/rs/vertebra-http/src/server.rs::serve_plain
    title: "Hyper 1.x HTTP/1.1 and auto builder configuration"
  - id: http-encode
    resource: repo:src/rs/vertebra-http/src/response/encode.rs::build_response_with_offloads
    title: "HTTP response assembly and offload headers"
  - id: data-backend
    resource: repo:tools/benchmarks/apps/_data_backend.py::DataBackend
    title: "Shared benchmark data, cache, and object-storage backend"
  - id: db-core
    resource: repo:tools/benchmarks/apps/db/core.py::WorldDriver
    title: "Benchmark database driver protocol and factory"
  - id: db-seed
    resource: repo:tools/benchmarks/apps/db/seed.py::seed_postgres_world_async
    title: "Idempotent SQLite and PostgreSQL benchmark table seeders"
  - id: db-postgres
    resource: repo:tools/benchmarks/apps/db/postgres.py::PostgresWorldDriver
    title: "Native PostgreSQL and Psycopg/asyncpg WorldDrivers"
  - id: db-orm
    resource: repo:tools/benchmarks/apps/_db_orm_drivers.py::SQLSpecWorldDriver
    title: "SQLSpec and Advanced Alchemy PostgreSQL/SQLite WorldDrivers"
  - id: app-native
    resource: repo:tools/benchmarks/apps/data_native.py::create_native_data_app
    title: "Vertebra native benchmark application"
  - id: scenarios
    resource: repo:tools/benchmarks/scenarios.py::SCENARIOS
    title: "Benchmark scenario catalog"
  - id: targets
    resource: repo:tools/benchmarks/targets.py::ALL_TARGETS
    title: "Benchmark target matrix and ports"
  - id: makefile
    resource: repo:Makefile
    title: "Canonical build, lint, test, and benchmark Makefile targets"
---

# External Benchmarks Suite & PostgreSQL Driver Ablation Matrix

<!-- truth: start -->
- Delivered in one dedicated PR on a new feature branch cut from `main`: Rust HTTP ingress compliance (`VERTEBRA_SERVER_HEADER`, `VERTEBRA_H1_PIPELINE_FLUSH`), full PostgreSQL driver/ORM benchmark parity (`vertebra-postgres`, `asyncpg`, `psycopg` sync/async, `SQLSpec`, `Advanced Alchemy`), compliant `/json`, `/plaintext`, `/fortunes`, and `/async-db` endpoints, and submission packages under `tools/benchmarks/external/`.
- `ServerConfig.server_header` (`None` default) and `ServerConfig.h1_pipeline_flush` (`false` default) are strictly opt-in so production server behavior is unchanged when unset.
- `DataBackend` and `WorldDriver` add `HelloMessage`, `FortuneRow`, `AsyncDbItem`, `encode_json_hello()`, `render_fortunes_html()` (XSS-escaped UTF-8 HTML), `VALID_DB_ADAPTERS` (`native`, `asyncpg`, `psycopg`, `sqlspec`, `advanced_alchemy`, `stdlib`), and idempotent `fortune` + `items` seeding.
- External submission packages under `tools/benchmarks/external/` cover **HttpArena** (`vertebra`, `vertebra-ft`, `vertebra-asgi`, `vertebra-rsgi`, `vertebra-sqlspec`, `vertebra-alchemy`), **The Benchmarker v2** (port `3000`, 6 routes), and local archived **TFB** (6 Dockerfiles), each using `ARG INSTALL_SOURCE=pypi|source` Dockerfiles.
- Zero benchmark code enters `src/py/vertebra/` wheel payloads; all Python benchmark code stays under `tools/benchmarks/`, tested offline in `src/py/tests/unit/tools/`.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

TechEmpower `FrameworkBenchmarks` was archived read-only on March 24, 2026 (`#10932`), shifting external visibility to **HttpArena** (`http-arena/HttpArena`) and **The Benchmarker** (`the-benchmarker/web-frameworks`) while retaining local `tfb` Docker execution for Round 23 reference runs[^research-tfb]. Vertebra already benchmarks `/db`, `/queries`, `/updates`, and `/cached-queries`, yet cannot pass external validation or cleanly isolate PostgreSQL driver vs HTTP server overhead for four reasons:

1. `vertebra-http` emits `Date` automatically via Hyper `1` but lacks an opt-in `Server` header and `pipeline_flush` control[^http-config][^http-server][^http-encode].
2. `data_native.py` and the ASGI/RSGI/WSGI apps return pre-encoded `JSON_HELLO_PAYLOAD` on `/json` (disallowed by both TFB and HttpArena), omit `/fortunes` and `/async-db`, and omit `/plaintext` on the data apps[^app-native][^research-tfb].
3. `PsycopgWorldDriver` conflates `psycopg` (sync) with `asyncpg` (async), lacking isolated `AsyncpgWorldDriver` and `PsycopgAsyncWorldDriver` (`psycopg_pool.AsyncConnectionPool`) selectors for clean 2D HTTP × Postgres driver ablation[^db-postgres].
4. No submission-ready external packages (`meta.json`, `config.yaml`, `benchmark_config.json`, dual-mode Dockerfiles, and entrypoints) exist for HttpArena, The Benchmarker v2, or local archived TFB[^research-tfb].

This spec designs a single consolidated PR implementing all four pieces end-to-end with offline contract tests, `Makefile` targets, and OKF knowledge updates.

### 1.2 Upstream Execution Baseline

- Execute on a **dedicated feature branch cut from `main`** (independent of `clean-break-overhaul`) and deliver in one signed-commit PR.
- Keep `src/py/vertebra/` wheels clean of benchmark dependencies and external app scripts; place all benchmark code under `tools/benchmarks/`, Rust opt-in config under `src/rs/vertebra-http/`, and unit tests under `src/py/tests/unit/tools/`.
- Preserve `pyproject.toml` dependency-group isolation (`--group bench` and `--group postgres-bench` only; free-threaded `3.14t`/`3.15t` targets use `vertebra-postgres` exclusively because `asyncpg` and `psycopg[binary]` are gated `<3.14`).

### 1.3 Code Analysis & Interface Summary

| Area | Files Examined (`path::Symbol`) | Public Interface & Dependency Category | Affected Docs / OKF Chapters |
| --- | --- | --- | --- |
| Rust HTTP Ingress | `src/rs/vertebra-http/src/config/mod.rs::ServerConfig`, `src/rs/vertebra-http/src/server.rs::serve_plain`, `src/rs/vertebra-http/src/response/encode.rs::build_response_with_offloads` | In-process Rust config & Hyper response pipeline (`VERTEBRA_SERVER_HEADER`, `VERTEBRA_H1_PIPELINE_FLUSH`) | `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md` |
| Benchmark Data Layer | `tools/benchmarks/apps/_data_backend.py::DataBackend`, `tools/benchmarks/apps/db/core.py::WorldDriver`, `tools/benchmarks/apps/db/seed.py::seed_postgres_world_async` | Internal harness port + DB/cache adapter (`Remote-owned`) | `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` |
| PostgreSQL Drivers & ORMs | `tools/benchmarks/apps/db/postgres.py::PostgresWorldDriver`, `tools/benchmarks/apps/_db_orm_drivers.py::SQLSpecWorldDriver` | Ports & Adapters over `vertebra-postgres`, `asyncpg`, `psycopg`/`psycopg_pool`, `sqlspec`, `advanced_alchemy` | `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` |
| Benchmark Apps & Matrix | `tools/benchmarks/apps/data_native.py::create_native_data_app`, `tools/benchmarks/scenarios.py::SCENARIOS`, `tools/benchmarks/targets.py::ALL_TARGETS` | Internal HTTP/ASGI/RSGI/WSGI apps & matrix CLI | `Makefile`, `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` |
| External Submissions | `tools/benchmarks/external/` (new) | Standalone Docker/app packages for HttpArena, The Benchmarker v2, and local TFB | `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md`, package `README.md`s |

### 1.4 Relevant OKF Knowledge Chapters & Skills

- [Benchmark Suite & Free-Threaded Python](../../knowledge/testing/benchmarks-and-free-threaded.md) — Matrix columns, `WorldDriver` parity, `--group bench` / `--group postgres-bench` isolation, and `3.14t`/`3.15t` rules.
- [HTTP Ingress, Request Pipeline & Native Routing](../../knowledge/architecture/http/ingress-and-routing.md) — `ServerConfig`, `ServerState`, `serve_plain`, and `build_response_with_offloads`.
- [http-ingress skill](../../../skills/http-ingress/SKILL.md) and [python-framework skill](../../../skills/python-framework/SKILL.md).

## 2. Requirements, Concrete Contracts & Architecture

### Requirements (`R1..R9`)

- **`R1` Opt-In Rust HTTP Benchmark Controls (`vertebra-http`)**:
  - Add `pub server_header: Option<HeaderValue>` (default `None`, populated from `VERTEBRA_SERVER_HEADER` via `HeaderValue::try_from` when non-empty, logging an invalid value warning instead of panicking) and `pub h1_pipeline_flush: bool` (default `false`, populated from `VERTEBRA_H1_PIPELINE_FLUSH`) on `ServerConfig`[^http-config].
  - Store `pub server_header: Option<HeaderValue>` on `ServerState` from `config.server_header.clone()`.
  - Pass `server_header: Option<&HeaderValue>` into `build_response_with_offloads`[^http-encode] (and `build_response` passing `None`), appending `header::SERVER` with `header_val.clone()` only when `!response.headers().contains_key(header::SERVER)`.
  - Pass `state.config.h1_pipeline_flush` to `http1::Builder::pipeline_flush(...)` in `serve_plain` and to `configure_auto_builder(&state.config, state.config.h1_pipeline_flush)` on cleartext HTTP/1.1 paths[^http-server].
  - `R2` Benchmark Models, XSS HTML Renderer, & `fortune`/`items` Seeders:
    - Add frozen `gc=False` `msgspec.Struct` types in `_data_backend.py`: `HelloMessage(message: str = "Hello, World!")`, `FortuneRow(id: int, message: str)`, and `AsyncDbItem(id: int, name: str, category: str, price: int, quantity: int)`[^data-backend].
    - Add `encode_json_hello() -> bytes` (instantiates `HelloMessage()` and calls `vertebra.utils.serializers.encode_json_bytes` per request) and `render_fortunes_html(rows: Sequence[FortuneRow]) -> bytes` (appends `FortuneRow(id=0, message="Additional fortune added at request time.")`, sorts by `message` ascending, renders UTF-8 HTML with `html.escape(row.message, quote=True)`).
  - Add `fortune` (12 canonical TFB rows or 200-row HttpArena dataset via `seed_count` parameter) and `items` (100 deterministic rows) table creation and idempotent advisory-locked seeding helpers in `db/seed.py`[^db-seed].
  - Extend `VALID_DB_ADAPTERS` to `frozenset({"native", "asyncpg", "psycopg", "sqlspec", "advanced_alchemy", "stdlib"})`, add `server_header: str = ""` to `DataBackendConfig` (`VTB_BENCH_SERVER_HEADER`), and extend `WorldDriver` in `db/core.py` with `fetch_fortunes_sync()`, `fetch_fortunes_async()`, `query_items_sync(min_price, max_price, limit)`, and `query_items_async(min_price, max_price, limit)`[^db-core].
- **`R3` Full PostgreSQL Driver & ORM Parity (`vertebra-postgres`, `asyncpg`, `psycopg`, `SQLSpec`, `Advanced Alchemy`)**:
  - Implement `AsyncpgWorldDriver` (`asyncpg.create_pool`) and `PsycopgAsyncWorldDriver` (`psycopg_pool.AsyncConnectionPool` + `psycopg_pool.ConnectionPool` sync) in `db/postgres.py`, keeping `PostgresWorldDriver` (`LeaseBroker` via `VERTEBRA_BROKER_SHM_FD` / `VTB_BENCH_BROKER_MODE=shm_broker`) and `PsycopgWorldDriver` (`stdlib` alias)[^db-postgres].
  - Implement `fetch_fortunes_*` and `query_items_*` across `PostgresWorldDriver`, `AsyncpgWorldDriver`, `PsycopgAsyncWorldDriver`, `PsycopgWorldDriver`, `SQLiteWorldDriver`, `Sqlite3WorldDriver`, `SQLSpecWorldDriver`, and `AdvancedAlchemyWorldDriver`[^db-postgres][^db-orm].
  - Wire `"asyncpg"` and `"psycopg"` in `db/core.py::build_world_driver`, enforcing clear runtime `ImportError`/`RuntimeError` hints (`uv sync --group postgres-bench`) if optional drivers are absent on `<3.14` or invoked on `>=3.14` free-threaded builds.
- **`R4` Compliant Data & Gateway Apps**:
  - Update `data_native.py`, `data_asgi.py`, `data_rsgi.py`, and `data_wsgi.py` so `/json` calls `encode_json_hello()` per request (never returning static `JSON_HELLO_PAYLOAD`), add `/plaintext` (`b"Hello, World!"`, `text/plain`), add `/fortunes` (`text/html; charset=utf-8`), and add `/async-db` (`GET /async-db?min_price=&max_price=&limit=` returning JSON list of `AsyncDbItem`)[^app-native].
  - When `backend.config.server_header` is non-empty, include `("server", backend.config.server_header)` on responses when running under non-Vertebra ASGI/RSGI baselines (e.g., Granian/Uvicorn) that do not set `VERTEBRA_SERVER_HEADER`.
- **`R5` 2D PostgreSQL Ablation Matrix (`scenarios.py`, `targets.py`, `cli.py`)**:
  - Add `"fortunes"` (`/fortunes`) and `"async_db"` (`/async-db`) to `SCENARIOS` plus presets `FORTUNE_SCENARIOS`, `HTTP_ARENA_DB_SCENARIOS`, and `TFB_FULL_SCENARIOS` in `scenarios.py`[^scenarios].
  - Add 2D Postgres ablation targets on unused ports `8171`–`8178` in `targets.py`: `vtb-data-asyncpg-4w` (`8171`), `vtb-data-psycopg-4w` (`8172`), `vtb-data-asgi-asyncpg-4w` (`8173`), `vtb-data-rsgi-asyncpg-4w` (`8174`), `vtb-data-sqlspec-upstream-4w` (`8175`), `vtb-data-aa-upstream-4w` (`8176`), `vtb-data-shm-asyncpg-4w` (`8177`), `vtb-data-shm-psycopg-4w` (`8178`), plus `"pg-ablation"` target preset in `cli.py`[^targets].
- **`R6` PR-Ready HttpArena Package (`tools/benchmarks/external/http_arena/`)**:
  - Create self-contained submission directories ready to copy 1:1 into `http-arena/HttpArena/frameworks/`:
    - `frameworks/vertebra/` (`frameworks` league, native `Vertebra` + `vertebra-http` + `vertebra-postgres` + `LeaseBroker`)
    - `frameworks/vertebra-ft/` (`frameworks` league, Python `3.14t`/`3.15t` free-threaded embedded + `vertebra-postgres`)
    - `frameworks/vertebra-asgi/` (`engines` league, `vertebra-server --asgi` + `asyncpg`)
    - `frameworks/vertebra-rsgi/` (`engines` league, `vertebra-server --interface rsgi` + `asyncpg`)
    - `frameworks/vertebra-sqlspec/` (`frameworks` league, `SQLSpec` + `vertebra-postgres`)
    - `frameworks/vertebra-alchemy/` (`frameworks` league, `Advanced Alchemy` `postgresql+vtb_async`)
  - Each entry contains its own self-contained `app.py` (no runtime `tools.*` or `../../` imports), `meta.json` (`type`, `league`, `maintainers`), `run.sh`, and `ARG INSTALL_SOURCE=pypi|source` `Dockerfile`, implementing HttpArena profiles: plaintext (`8080`), TLS (`8081` / `8443`), `h2c` (`8082`), dynamic JSON (`/data/dataset.json` loaded at startup and encoded per request via `encode_json_bytes`), full-body upload consumption (`POST /upload` via `RequestBody[bytes]` / ASGI `receive()`), `/async-db`, `/fortunes`, and unary gRPC.
- **`R7` PR-Ready The Benchmarker v2 Package (`tools/benchmarks/external/the_benchmarker/python/vertebra/`)**:
  - Implement `config.yaml` (omitting `specs: v1`, selecting v2), `Dockerfile` (`ARG INSTALL_SOURCE=pypi|source`), `app.py` (self-contained against `vertebra`) listening on port `3000` with all 6 mandatory v2 routes (`GET /`, `GET /user/{id}` JSON ID, `POST /user`, JSON encode via `encode_json_bytes`, JSON decode 100-item payload via `decode_json`, multipart upload via `MultipartBody[bytes]` / `RequestBody[bytes]`), and `README.md`.
- **`R8` Local Archived TFB Reference Suite (`tools/benchmarks/external/techempower/frameworks/Python/vertebra/`)**:
  - Implement `benchmark_config.json` defining all 6 permutations (`default` native `vertebra-postgres` + `LeaseBroker`, `vertebra-ft`, `vertebra-asyncpg`, `vertebra-psycopg`, `vertebra-sqlspec`, `vertebra-alchemy`) mapped to `/json`, `/plaintext`, `/db`, `/queries?queries=`, `/fortunes`, `/updates?queries=`, `/cached-queries?count=`, a self-contained `app.py` (zero `tools.*` imports), and 6 matching `*.dockerfile`s (`VERTEBRA_SERVER_HEADER=vertebra`, `VERTEBRA_H1_PIPELINE_FLUSH=1`, `ARG INSTALL_SOURCE=pypi|source`).
- **`R9` Offline Validation Tests, `Makefile` & OKF Knowledge Sync**:
  - Add offline unit tests verifying driver SQL/ORM parity (`test_external_bench_drivers.py`), native/gateway `/json` dynamic encoding, `/fortunes` XSS escaping, `/async-db` schema, new matrix targets/scenarios, and structural/schema validation of every external `meta.json`, `config.yaml`, `benchmark_config.json`, `Dockerfile`, and app entrypoint (`test_external_benchmark_submissions.py`) without requiring Docker or live PostgreSQL.
  - Add `Makefile` targets (`bench-pg-ablation`, `bench-external-check`)[^makefile] and OKF knowledge sync (`benchmarks-and-free-threaded.md`, `ingress-and-routing.md`).

### Shared Interfaces & `Caller -> Interface -> Collaborator` Map

```text
HTTP Client / Load Driver (oha | h2load | Http11Probe | wrk | tfb)
  -> vertebra_http::server::serve_plain (h1_pipeline_flush)
  -> vertebra_http::response::encode::build_response_with_offloads (server_header)
  -> Data / External App (data_native.py | data_asgi.py | data_rsgi.py | external app.py)
  -> DataBackend (encode_json_hello | render_fortunes_html | get_worlds | update_worlds | query_items)
  -> WorldDriver (PostgresWorldDriver | AsyncpgWorldDriver | PsycopgAsyncWorldDriver | SQLSpecWorldDriver | AdvancedAlchemyWorldDriver | SQLiteWorldDriver)
```

### Non-Goals / Out-of-Scope

- No upstream PRs or forks to archived `TechEmpower/FrameworkBenchmarks`.
- No MySQL, MariaDB, MongoDB, Oracle, MSSQL, or Spanner external benchmark Dockerfiles in this PR.
- No `Stripped` / pre-serialized response shortcuts that bypass per-request JSON encoding or body reads.
- No benchmark runtime dependencies or benchmark apps added inside `src/py/vertebra/` wheel distributions.
- No public Zensical documentation pages under `docs/` in this PR (benchmark docs are deferred until benchmark runs are finalized).

### Failure Modes & Invariants

- **Default zero-regression invariant**: When `VERTEBRA_SERVER_HEADER` and `VERTEBRA_H1_PIPELINE_FLUSH` are unset, `ServerConfig::default()` keeps `server_header: None` and `h1_pipeline_flush: false`.
- **Invalid `VERTEBRA_SERVER_HEADER`**: Non-ASCII or CR/LF header values log an `eprintln!` warning and leave `server_header = None` rather than panicking at startup.
- **XSS safety on `/fortunes`**: Every `FortuneRow.message` is escaped via `html.escape(message, quote=True)` inside `render_fortunes_html()`, neutralizing `<`, `>`, `&`, `"`, and `'` before UTF-8 encoding.
- **Free-threaded safety invariant**: `asyncpg` and `psycopg[binary]` targets fail fast with an explicit message if executed under GIL-disabled `3.14t`/`3.15t`; `vertebra-ft` runs exclusively on `vertebra-postgres`.
- **External package integrity**: `test_external_benchmark_submissions.py` parses every JSON/YAML/Dockerfile manifest and verifies port numbers, route names, `INSTALL_SOURCE` build args, and absence of pre-encoded `/json` shortcuts offline.

### Alternatives Considered

1. **Injecting `Server` header in Python middleware vs Rust `ServerConfig` (`Selected`)**: Injecting `Server` in Python slows every handler with header tuple allocations; `ServerConfig.server_header: Option<HeaderValue>` keeps `HeaderValue::clone()` O(1) inside Rust while remaining off by default.
2. **PyPI-only Dockerfiles vs Dual-Mode `ARG INSTALL_SOURCE=pypi|source` (`Selected`)**: Pure `pip install vertebra-postgres` breaks local Docker verification before a release tag publishes all companion wheels; `ARG INSTALL_SOURCE=pypi|source` enables immediate local testing from repo source and seamless PyPI builds once tagged.
3. **Single HttpArena entry vs Separate `frameworks` and `engines` entries (`Selected`)**: Submitting only `vertebra` mixes HTTP engine and database driver variables; separating `frameworks` (`vertebra-postgres`) and `engines` (`asyncpg` on `vertebra-asgi`/`vertebra-rsgi`) matches HttpArena's leaderboard leagues cleanly.

## 3. Documentation & OKF Knowledge Plan

Checklist status: `[0/3 files documented]`

| Target File | Planned Update | Owning Task |
| --- | --- | --- |
| `Makefile`[^makefile] | Document `bench-pg-ablation` and `bench-external-check` targets | `ch04:t01` |
| `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` | Document `asyncpg`/`psycopg` ablation adapters, `/fortunes`/`/async-db` endpoints, and `tools/benchmarks/external/` packages | `ch04:t02` |
| `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md` | Document `ServerConfig.server_header` (`VERTEBRA_SERVER_HEADER`) and `h1_pipeline_flush` (`VERTEBRA_H1_PIPELINE_FLUSH`) | `ch04:t02` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Chapter | Task(s) | Verification |
| --- | --- | --- | --- |
| `R1` Opt-in `server_header` & `h1_pipeline_flush` | `ch01-http-ingress-and-pg-drivers` | `ch01:t01` | `cargo test -p vertebra-http --lib` |
| `R2` `HelloMessage`, `FortuneRow`, `AsyncDbItem`, `fortune`/`items` seed | `ch01-http-ingress-and-pg-drivers` | `ch01:t02`, `ch01:t04` | `test_external_bench_drivers.py` |
| `R3` `AsyncpgWorldDriver`, `PsycopgAsyncWorldDriver`, ORM & SQLite parity | `ch01-http-ingress-and-pg-drivers` | `ch01:t03`, `ch01:t04` | `test_external_bench_drivers.py` |
| `R4` Dynamic `/json`, `/plaintext`, `/fortunes`, `/async-db` on all apps | `ch02-benchmark-endpoints-and-matrix` | `ch02:t01`, `ch02:t03` | `test_data_apps_native.py`, `test_data_apps_gateways.py` |
| `R5` 2D Postgres ablation scenarios, targets (`8171`–`8178`), `pg-ablation` CLI | `ch02-benchmark-endpoints-and-matrix` | `ch02:t02`, `ch02:t03` | `test_matrix_targets_and_scenarios.py` |
| `R6` HttpArena `frameworks` + `engines` + ORM submission package | `ch03-external-submission-packages` | `ch03:t01`, `ch03:t04` | `test_external_benchmark_submissions.py` |
| `R7` The Benchmarker v2 port `3000` submission package | `ch03-external-submission-packages` | `ch03:t02`, `ch03:t04` | `test_external_benchmark_submissions.py` |
| `R8` Local archived TFB 6-permutation reference package | `ch03-external-submission-packages` | `ch03:t03`, `ch03:t04` | `test_external_benchmark_submissions.py` |
| `R9` `Makefile` targets & OKF knowledge sync | `ch04-makefile-docs-and-okf-sync` | `ch04:t01`, `ch04:t02` | `make lint`, `make bench-external-check`, `flow okf validate` |

## 5. Implementation Plan

### Chapters

- [ ] `ch01-http-ingress-and-pg-drivers` — Opt-in HTTP ingress headers/pipelining, benchmark models, `fortune`/`items` seeders, and `AsyncpgWorldDriver`/`PsycopgAsyncWorldDriver` parity (chapters/ch01-http-ingress-and-pg-drivers/spec.md)
- [ ] `ch02-benchmark-endpoints-and-matrix` — Dynamic `/json`, `/plaintext`, `/fortunes`, `/async-db` across native/ASGI/RSGI/WSGI apps plus 2D Postgres ablation targets (chapters/ch02-benchmark-endpoints-and-matrix/spec.md)
- [ ] `ch03-external-submission-packages` — PR-ready external packages for HttpArena, The Benchmarker v2, and local archived TFB plus offline contract tests (chapters/ch03-external-submission-packages/spec.md)
- [ ] `ch04-makefile-docs-and-okf-sync` — `Makefile` targets, OKF knowledge updates, and full PR verification (chapters/ch04-makefile-docs-and-okf-sync/spec.md)

### Chapter / Phase Recovery Checkpoint

During `ch01` and `ch02`, run the chapter-local checkpoints listed in each chapter spec (`< 60s`). Once `ch03` creates `test_external_benchmark_submissions.py`, run the combined fast suite across all chapters (`< 60s`):

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --lib && uv run --no-sync pytest src/py/tests/unit/tools/test_external_bench_drivers.py src/py/tests/unit/tools/test_data_apps_native.py src/py/tests/unit/tools/test_data_apps_gateways.py src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py src/py/tests/unit/tools/test_external_benchmark_submissions.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

`external-benchmarks-suite` is in `state: planned` (`plan_revision: 3`, `status: stable`, `plan_commit: 78303f46`) across 4 chapters and 13 tasks. No implementation tasks have started; execution awaits branch creation from `main`.

[^research-tfb]: `.agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md` — Primary-Source Audit: TechEmpower Status, Requirements, and Active Alternatives.
[^http-config]: `src/rs/vertebra-http/src/config/mod.rs::ServerConfig` — Rust HTTP server configuration and env parsing.
[^http-server]: `src/rs/vertebra-http/src/server.rs::serve_plain` — Hyper 1.x HTTP/1.1 and auto builder configuration.
[^http-encode]: `src/rs/vertebra-http/src/response/encode.rs::build_response_with_offloads` — HTTP response assembly and offload headers.
[^data-backend]: `tools/benchmarks/apps/_data_backend.py::DataBackend` — Shared benchmark data, cache, and object-storage backend.
[^db-core]: `tools/benchmarks/apps/db/core.py::WorldDriver` — Benchmark database driver protocol and factory.
[^db-seed]: `tools/benchmarks/apps/db/seed.py::seed_postgres_world_async` — Idempotent SQLite and PostgreSQL benchmark table seeders.
[^db-postgres]: `tools/benchmarks/apps/db/postgres.py::PostgresWorldDriver` — Native PostgreSQL and Psycopg/asyncpg WorldDrivers.
[^db-orm]: `tools/benchmarks/apps/_db_orm_drivers.py::SQLSpecWorldDriver` — SQLSpec and Advanced Alchemy PostgreSQL/SQLite WorldDrivers.
[^app-native]: `tools/benchmarks/apps/data_native.py::create_native_data_app` — Vertebra native benchmark application.
[^scenarios]: `tools/benchmarks/scenarios.py::SCENARIOS` — Benchmark scenario catalog.
[^targets]: `tools/benchmarks/targets.py::ALL_TARGETS` — Benchmark target matrix and ports.
[^makefile]: `Makefile` — Canonical build, lint, test, and benchmark Makefile targets.
