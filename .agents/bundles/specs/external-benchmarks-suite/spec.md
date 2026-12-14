---
type: Spec
flow_id: external-benchmarks-suite
kind: Spec
parent_prd: null
title: "External Benchmarks Suite & PostgreSQL Driver Ablation Matrix"
description: "Consolidated PR adding opt-in HTTP Server header and pipelining flush controls, PostgreSQL driver and SQLSpec SHM proxy ablation parity (vertebra-postgres, asyncpg, psycopg, SQLSpec ProxyAsyncConfig, Advanced Alchemy), compliant /fortunes and /async-db endpoints, lean PR-ready packages for HttpArena (3 entries), The Benchmarker v2 (1 entry), and local archived TFB (3 Dockerfiles), plus Makefile targets and OKF sync."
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
plan_revision: 4
plan_commit: 5a018240
state_revision: 1
last_verified_checkpoint: null
last_reviewed_chapter: null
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
  - postgres
  - sqlspec
  - http-ingress
  - http-arena
  - techempower
  - okf-docs
sources:
  - id: research-tfb
    resource: repo:.agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md
    title: "Primary-Source Audit: External HTTP/Database Benchmark Contracts and PostgreSQL Ablation"
  - id: http-config
    resource: repo:src/rs/vertebra-http/src/config/mod.rs::ServerConfig
    title: "Rust HTTP server configuration and env parsing"
  - id: http-server
    resource: repo:src/rs/vertebra-http/src/server.rs::serve_plain
    title: "Hyper 1.x HTTP/1.1 and auto builder configuration"
  - id: http-dispatch
    resource: repo:src/rs/vertebra-http/src/response/mod.rs::dispatch_request
    title: "Unified HTTP/1.1, HTTP/2, and HTTP/3 request dispatch path"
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
    title: "Native PostgreSQL, asyncpg, and psycopg WorldDrivers"
  - id: db-orm
    resource: repo:tools/benchmarks/apps/_db_orm_drivers.py::SQLSpecWorldDriver
    title: "SQLSpec (native, upstream, SHM proxy) and Advanced Alchemy WorldDrivers"
  - id: sqlspec-proxy
    resource: repo:src/py/vertebra/extensions/sqlspec/plugin.py::ProxyAsyncConfig
    title: "SQLSpec SHM broker proxy config"
  - id: app-native
    resource: repo:tools/benchmarks/apps/data_native.py::create_native_data_app
    title: "Vertebra native benchmark application"
  - id: app-frameworks
    resource: repo:tools/benchmarks/apps/data_frameworks.py::SUPPORTED_FRAMEWORK_BASELINES
    title: "Framework baseline benchmark applications"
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
- Delivered in one PR on a dedicated feature branch cut from `main`: opt-in Rust HTTP ingress controls (`VERTEBRA_SERVER_HEADER`, `VERTEBRA_H1_PIPELINE_FLUSH`), PostgreSQL driver and SQLSpec SHM proxy ablation (`vertebra-postgres`, `asyncpg`, `psycopg`, SQLSpec `ProxyAsyncConfig`, `Advanced Alchemy`), compliant `/json`, `/plaintext`, `/fortunes`, and `/async-db` endpoints, and lean external packages under `tools/benchmarks/external/`.
- `ServerConfig.server_header` (`None` default) and `ServerConfig.h1_pipeline_flush` (`false` default) are opt-in so production server behavior is unchanged when unset; `Server` header injection happens once inside `dispatch_request` across HTTP/1.1, HTTP/2, and HTTP/3.
- `DataBackend` and `WorldDriver` add `HelloMessage`, `FortuneRow`, `AsyncDbRating`, `AsyncDbItem` (9-column HttpArena schema), `AsyncDbResponse`, `encode_json_hello()`, `render_fortunes_html()`, `VALID_DB_ADAPTERS` (`native`, `asyncpg`, `psycopg`, `sqlspec`, `advanced_alchemy`, `stdlib`), `VALID_DB_ADAPTER_FLAVORS` (`vertebra`, `upstream`, `upstream_asyncpg`, `upstream_psycopg`), `strip_shm_broker_dsn()`, and idempotent `fortune` (12 or 200 rows) + `items` seeding.
- Internal `pg-ablation` adds 5 four-worker `Topology.SHM` targets (`8171`–`8175`) comparing raw `asyncpg`/`psycopg`, upstream SQLSpec `AsyncpgConfig`, and SQLSpec `ProxyAsyncConfig` with SHM leases (`asyncpg` and `psycopg`) alongside existing SHM native/ORM and Granian baselines.
- External packages under `tools/benchmarks/external/` stay lean: 3 **HttpArena** entries (`vertebra`, `vertebra-asgi`, `vertebra-grpc`), 1 **The Benchmarker v2** entry (`python/vertebra/`), and 3 local archived **TFB** Dockerfiles (`vertebra.dockerfile`, `vertebra-ft.dockerfile`, `vertebra-sqlspec.dockerfile`).
- Zero benchmark code enters `src/py/vertebra/` wheel payloads; all Python benchmark code lives under `tools/benchmarks/` and is verified offline in `src/py/tests/unit/tools/`.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

TechEmpower `FrameworkBenchmarks` was archived read-only on March 24, 2026 (`#10932`), making **HttpArena** (`http-arena/HttpArena`) and **The Benchmarker** (`the-benchmarker/web-frameworks`) the primary external benchmarks while preserving local `tfb` Docker execution for Round 23 reference runs[^research-tfb]. Vertebra benchmarks `/db`, `/queries`, `/updates`, and `/cached-queries` today, but four gaps block external validation and accurate PostgreSQL SHM ablation:

1. `vertebra-http` emits `Date` via Hyper `1` but lacks opt-in `Server` header injection and HTTP/1.1 `pipeline_flush` control[^http-config][^http-server][^http-dispatch].
2. `data_native.py`, the ASGI/RSGI/WSGI apps, and `data_frameworks.py` return static `JSON_HELLO_PAYLOAD` bytes on `/json` instead of serializing per request, and omit `/plaintext`, `/fortunes`, and `/async-db` on the data apps[^app-native][^app-frameworks][^research-tfb].
3. `PsycopgWorldDriver` mixes `psycopg` (sync) with `asyncpg` (async), and `SQLSpecWorldDriver` does not yet exercise `ProxyAsyncConfig` over `AsyncpgConfig` and `PsycopgAsyncConfig` under SHM leases (`AsyncBrokerTransport`), preventing a direct measurement of SHM connection brokering across native and third-party drivers[^db-postgres][^db-orm][^sqlspec-proxy].
4. No external packages exist matching the verified upstream contracts of HttpArena (`meta.json`, multi-port launcher, Jinja2 `/fortunes`, 9-column `/async-db`, `POST /json?k=`, TLS `POST /echo`, `benchmark.proto`), The Benchmarker v2 (`config.yaml` with `specs: v2`, `pyproject.toml`, `server.py` passing `.spec/v2/*.feature`), or local archived TFB[^research-tfb].

This spec covers all four areas in one PR with offline contract tests, `Makefile` targets, and OKF knowledge updates.

### 1.2 Upstream Execution Baseline

- Implement on a dedicated feature branch cut from `main` and deliver in one signed-commit PR.
- Keep `src/py/vertebra/` wheels free of benchmark code and dependencies; keep benchmark code under `tools/benchmarks/`, opt-in Rust config under `src/rs/vertebra-http/`, and offline tests under `src/py/tests/unit/tools/`.
- Keep `pyproject.toml` dependency groups isolated (`--group bench` and `--group postgres-bench` only, adding `psycopg[binary,pool]>=3.2,<3.4; python_version < '3.14'` to `postgres-bench`; free-threaded `3.14t`/`3.15t` targets use `vertebra-postgres` exclusively because `asyncpg` and `psycopg[binary,pool]` require `<3.14`).

### 1.3 Code Analysis & Interface Summary

| Area | Files Examined | Public Interface & Dependency Category | Affected Docs / OKF Chapters |
| --- | --- | --- | --- |
| Rust HTTP Ingress | `src/rs/vertebra-http/src/config/mod.rs::ServerConfig`, `src/rs/vertebra-http/src/server.rs::serve_plain`, `src/rs/vertebra-http/src/response/mod.rs::dispatch_request` | In-process Rust config and unified HTTP/1.1, HTTP/2, HTTP/3 response pipeline (`VERTEBRA_SERVER_HEADER`, `VERTEBRA_H1_PIPELINE_FLUSH`) | `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md` |
| Benchmark Data Layer | `tools/benchmarks/apps/_data_backend.py::DataBackend`, `tools/benchmarks/apps/db/core.py::WorldDriver`, `tools/benchmarks/apps/db/seed.py::seed_postgres_world_async` | Internal benchmark port, 9-column `items` and `fortune` seeders, DSN sanitizer | `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` |
| PostgreSQL Drivers & SQLSpec Proxy | `tools/benchmarks/apps/db/postgres.py::PostgresWorldDriver`, `tools/benchmarks/apps/_db_orm_drivers.py::SQLSpecWorldDriver`, `src/py/vertebra/extensions/sqlspec/plugin.py::ProxyAsyncConfig` | Ports & Adapters over `vertebra-postgres`, `asyncpg`, `psycopg`/`psycopg_pool`, SQLSpec (`vertebra`, `upstream_asyncpg`, `upstream_psycopg` with optional SHM `ProxyAsyncConfig`), and `advanced_alchemy` | `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` |
| Benchmark Apps & Matrix | `tools/benchmarks/apps/data_native.py::create_native_data_app`, `tools/benchmarks/apps/data_frameworks.py::SUPPORTED_FRAMEWORK_BASELINES`, `tools/benchmarks/scenarios.py::SCENARIOS`, `tools/benchmarks/targets.py::ALL_TARGETS` | Internal HTTP/ASGI/RSGI/WSGI/framework apps and `pg-ablation` CLI preset | `Makefile`, `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` |
| External Submissions | `tools/benchmarks/external/` (new) | Standalone packages for HttpArena (3 entries), The Benchmarker v2 (1 entry), and local TFB (3 Dockerfiles) | `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md`, package `README.md`s |

### 1.4 Relevant OKF Knowledge Chapters & Skills

- [Benchmark Suite & Free-Threaded Python](../../knowledge/testing/benchmarks-and-free-threaded.md) — Matrix columns, `WorldDriver` parity, `--group bench` / `--group postgres-bench` isolation, and `3.14t`/`3.15t` rules.
- [HTTP Ingress, Request Pipeline & Native Routing](../../knowledge/architecture/http/ingress-and-routing.md) — `ServerConfig`, `ServerState`, `serve_plain`, and `dispatch_request`.
- [SQLSpec, Alchemy & Dialects](../../knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md) and [SHM Broker & Leases](../../knowledge/domains/data/broker-and-shm-leases.md).
- [http-ingress skill](../../../skills/http-ingress/SKILL.md) and [python-framework skill](../../../skills/python-framework/SKILL.md).

## 2. Requirements, Concrete Contracts & Architecture

### Requirements (`R1..R9`)

- **`R1` Opt-In Rust HTTP Benchmark Controls (`vertebra-http`)**:
  - Add `pub server_header: Option<http::HeaderValue>` (default `None`, parsed from `VERTEBRA_SERVER_HEADER`, logging an `eprintln!` warning on invalid header bytes instead of panicking) and `pub h1_pipeline_flush: bool` (default `false`, parsed from `VERTEBRA_H1_PIPELINE_FLUSH`) on `ServerConfig`[^http-config].
  - Cache `pub server_header: Option<HeaderValue>` on `ServerState`.
  - Add `pub(crate) fn apply_server_header(headers: &mut HeaderMap, server_header: Option<&HeaderValue>)` in `src/rs/vertebra-http/src/response/mod.rs` and invoke it once inside `dispatch_request`[^http-dispatch] right beside `Alt-Svc` injection, inserting `header::SERVER` via `HeaderValue::clone()` only when `Some` and `!headers.contains_key(header::SERVER)`. This covers HTTP/1.1, HTTP/2, HTTP/3, static mounts, and error paths without changing `build_response_with_offloads`.
  - Pass `state.config.h1_pipeline_flush` to `.pipeline_flush(...)` and cleartext `configure_auto_builder(&state.config, state.config.h1_pipeline_flush)` inside `serve_plain`[^http-server].
- **`R2` Benchmark Models, XSS HTML Renderer, DSN Sanitizer & `fortune`/`items` Seeders**:
  - Add `msgspec.Struct` models in `tools/benchmarks/apps/_data_backend.py`[^data-backend]: `HelloMessage(message: str = "Hello, World!")`, `FortuneRow(id: int, message: str)`, `AsyncDbRating(score: float, count: int)`, `AsyncDbItem(id: int, name: str, category: str, price: int, quantity: int, active: bool, tags: list[str], rating: AsyncDbRating)`, and `AsyncDbResponse(items: list[AsyncDbItem], count: int)`.
  - Add `encode_json_hello() -> bytes` (instantiates `HelloMessage()` and calls `encode_json_bytes` per request) and `render_fortunes_html(rows: Sequence[FortuneRow]) -> bytes` (appends `FortuneRow(id=0, message="Additional fortune added at request time.")`, sorts ordinally by `row.message`, escapes `row.message` via `html.escape(..., quote=True)`, and encodes UTF-8 HTML).
  - Add `fortune_seed_rows(count: int = 12)` (supporting both `12` TFB canonical rows and `200` HttpArena rows matching `pgdb-seed.sql`) and `item_seed_rows(count: int = 100)` (9-column HttpArena schema: `id`, `name`, `category`, `price`, `quantity`, `active`, `tags` JSONB in Postgres / JSON text in SQLite, `rating_score`, `rating_count`) plus idempotent advisory-locked PostgreSQL and SQLite seeders in `tools/benchmarks/apps/db/seed.py`[^db-seed].
  - Extend `VALID_DB_ADAPTERS` to `frozenset({"native", "asyncpg", "psycopg", "sqlspec", "advanced_alchemy", "stdlib"})`, extend `VALID_DB_ADAPTER_FLAVORS` to `frozenset({"vertebra", "upstream", "upstream_asyncpg", "upstream_psycopg"})`, add `server_header: str = ""` (`VTB_BENCH_SERVER_HEADER`) to `DataBackendConfig`, add `strip_shm_broker_dsn(dsn: str) -> str` to `tools/benchmarks/apps/db/core.py`[^db-core], and extend `WorldDriver` with `fetch_fortunes_sync`, `fetch_fortunes_async`, `query_items_sync(min_price, max_price, limit)`, and `query_items_async(min_price, max_price, limit)` (`limit` clamped `[1, 50]`, default `50`).
- **`R3` PostgreSQL Driver & SQLSpec SHM Proxy Parity**:
  - Update `[dependency-groups].postgres-bench` in `pyproject.toml` (and `uv.lock`) to `"psycopg[binary,pool]>=3.2,<3.4; python_version < '3.14'"` so `psycopg_pool` installs with `uv sync --group postgres-bench`.
  - Implement isolated `AsyncpgWorldDriver` (`asyncpg.create_pool`) and `PsycopgAsyncWorldDriver` (`psycopg_pool.AsyncConnectionPool` + `psycopg_pool.ConnectionPool`) in `tools/benchmarks/apps/db/postgres.py`[^db-postgres], stripping `shm_broker` query params before connecting and raising actionable `RuntimeError` citing `POSTGRES_BENCH_INSTALL_HINT` when optional packages are absent or invoked on `>=3.14` free-threaded builds.
  - Extend `SQLSpecWorldDriver` in `tools/benchmarks/apps/_db_orm_drivers.py`[^db-orm] so `db_adapter_flavor` supports `"vertebra"` (`PostgresAsyncConfig`/`PostgresSyncConfig`), `"upstream"` / `"upstream_asyncpg"` (`AsyncpgConfig`), and `"upstream_psycopg"` (`PsycopgAsyncConfig`/`PsycopgSyncConfig`). Widen `ensure_task_context()` checks to `self.flavor != "vertebra"`. When `broker_mode == "shm_broker"` on `"upstream_asyncpg"` or `"upstream_psycopg"`, wrap the upstream SQLSpec config in `ProxyAsyncConfig(upstream_cfg, broker=async_broker)`[^sqlspec-proxy] (and `ProxySyncConfig` for sync), strip `shm_broker` from the upstream DSN, use `$1..$3` for asyncpg/vertebra and `%s` for psycopg, and `await` `cfg.provider.close()`, pool teardown, and `async_broker.close()` in `aclose()`.
  - Implement `fetch_fortunes_*` and `query_items_*` across all `WorldDriver` classes (`PostgresWorldDriver`, `AsyncpgWorldDriver`, `PsycopgAsyncWorldDriver`, `PsycopgWorldDriver`, `SQLiteWorldDriver`, `Sqlite3WorldDriver`, `SQLSpecWorldDriver`, `AdvancedAlchemyWorldDriver`) and wire `"asyncpg"` and `"psycopg"` in `tools/benchmarks/apps/db/core.py::build_world_driver`.
- **`R4` Compliant Data, Gateway & Framework Apps**:
  - Update `data_native.py`, `data_asgi.py`, `data_rsgi.py`, `data_wsgi.py`, and `data_frameworks.py`[^app-native][^app-frameworks] so `/json` calls `encode_json_hello()` per request (never returning static `JSON_HELLO_PAYLOAD`).
  - Add `/plaintext` (`b"Hello, World!"`, `text/plain`), `/fortunes` (`text/html; charset=utf-8`), and `/async-db?min=&max=&limit=` (returning `AsyncDbResponse(items=..., count=len(items))` JSON, accepting `min`/`max` as primary params with `min_price`/`max_price` fallback, `limit` clamped `[1, 50]`, default `50`) across `data_native.py`, `data_asgi.py`, `data_rsgi.py`, and `data_wsgi.py`.
  - When `backend.config.server_header` is non-empty, emit `("server", backend.config.server_header)` on responses for non-Vertebra ASGI/RSGI/WSGI baselines.
- **`R5` Lean Internal PostgreSQL SHM Ablation Matrix (`scenarios.py`, `targets.py`, `cli.py`)**:
  - Add `"fortunes"` (`/fortunes`) and `"async_db"` (`/async-db?min=10&max=50&limit=50`) to `SCENARIOS` plus `FORTUNE_SCENARIOS`, `HTTP_ARENA_DB_SCENARIOS`, and `TFB_FULL_SCENARIOS` in `tools/benchmarks/scenarios.py`[^scenarios].
  - Add 5 four-worker `Topology.SHM` ablation targets on unused ports `8171`–`8175` in `tools/benchmarks/targets.py`[^targets] (40-connection total budget):
    1. `vtb-data-shm-asyncpg-4w` (`8171`, raw `asyncpg`, `per_worker`)
    2. `vtb-data-shm-psycopg-4w` (`8172`, raw `psycopg` async, `per_worker`)
    3. `vtb-data-sqlspec-asyncpg-4w` (`8173`, upstream SQLSpec `AsyncpgConfig`, `per_worker`)
    4. `vtb-data-sqlspec-asyncpg-shm-broker-4w` (`8174`, SQLSpec `ProxyAsyncConfig(AsyncpgConfig, broker=...)`, `shm_broker`, without `?shm_broker=true` on the DSN)
    5. `vtb-data-sqlspec-psycopg-shm-broker-4w` (`8175`, SQLSpec `ProxyAsyncConfig(PsycopgAsyncConfig, broker=...)`, `shm_broker`, without `?shm_broker=true` on the DSN)
  - Export `PG_ABLATION_TARGETS` combining these 5 new targets with existing `vtb-data-shm-native-4w`, `vtb-data-shm-native-4w-broker`, `vtb-data-sqlspec-native-4w`, `vtb-data-sqlspec-shm-4w-broker`, `vtb-data-aa-native-4w`, `vtb-data-aa-shm-4w-broker`, and `granian-asgi-data-{stdlib,sqlspec,aa}`, and wire `"pg-ablation"` plus the new scenario presets into `tools/benchmarks/cli.py`.
- **`R6` Lean PR-Ready HttpArena Package (`tools/benchmarks/external/http_arena/`)**:
  - Create 3 self-contained entry directories ready to copy 1:1 into `http-arena/HttpArena/frameworks/` (zero runtime `tools.*` or `../../` imports, default `ARG INSTALL_SOURCE=pypi` with `source` fallback):
    1. `frameworks/vertebra/`: `type: "emerging"`, `mode: "standard"`, `engine: "vertebra-http"`, `completeness`, `spec: ["h1", "h2", "h3", "ws"]`, `maintainers: ["cofin"]`; native `Vertebra` + `vertebra-postgres` + SHM `LeaseBroker`, `CompressionConfig` (gzip/br), built-in Rust static mount `/static` -> `/data/static` (`precompressed=True`), Jinja2 `templates/fortunes.html` (`autoescape=True`), `/baseline11`, `/baseline2`, `/pipeline`, `/delay/{ms}`, `/json/{count}?m=`, `POST /json?k=` (strict RFC 8259 + recursive array reverse/rotate), TLS `POST /echo` (byte-exact `application/octet-stream`), `/ws` echo, `/async-db?min=&max=&limit=` (9-column `items`), and multi-port `launcher.py` (`:8080`, `:8081` TLS, `:8082` H2C, `:8443` H2+H3 TLS).
    2. `frameworks/vertebra-asgi/`: `type: "engine"`, `engine: "vertebra-http"` (omits `mode` and `completeness`), `spec: ["h1"]`, raw ASGI app loading `asyncpg` via `import_optional`, `launcher.py` (`:8080`, `:8081` TLS), `Dockerfile`.
    3. `frameworks/vertebra-grpc/`: `type: "emerging"`, `mode: "standard"` (omits `completeness`), `tests: ["unary-grpc", "unary-grpc-tls"]`, `GrpcServiceRegistry` protobuf handler for `/benchmark.BenchmarkService/GetSum` (`SumRequest` / `SumReply` exposing `SerializeToString` and `FromString` for native protobuf resolution), `launcher.py` (`:8080` with `VERTEBRA_H2C=1`, `:8443` TLS), `Dockerfile`.
  - Exclude `^tools/benchmarks/external/` from bulk `[tool.mypy]` in `pyproject.toml` (avoiding duplicate-module `app.py`/`launcher.py` collisions across standalone directories) and run per-entry `mypy` checks in `make bench-external-check`.
- **`R7` PR-Ready The Benchmarker v2 Package (`tools/benchmarks/external/the_benchmarker/python/vertebra/`)**:
  - Ship upstream Mustache-compatible layout: `config.yaml` (explicit `specs: v2`, `reviewers: [cofin]`, `language.engines.vertebra` running `vtb run server:app --host 0.0.0.0 --port 3000 --workers $(nproc) --no-banner` with `VERTEBRA_ACCESS_LOG=0`), `pyproject.toml`, `server.py` (all 6 `.spec/v2/*.feature` routes with exact `415`/query/ASCII/checksum/SHA-256 edge cases), and `README.md`.
- **`R8` Lean Local Archived TFB Reference Suite (`tools/benchmarks/external/techempower/frameworks/Python/vertebra/`)**:
  - Ship `benchmark_config.json`, self-contained `app.py` (zero `tools.*` imports), `README.md`, and 3 Dockerfiles: `vertebra.dockerfile` (`default`, native `vertebra-postgres` + SHM `LeaseBroker`, `orm: Raw`), `vertebra-ft.dockerfile` (`3.14t`/`3.15t` free-threaded + `vertebra-postgres`, `orm: Raw`), and `vertebra-sqlspec.dockerfile` (`SQLSpec` + `vertebra-postgres`, `orm: Micro`), each setting `VERTEBRA_SERVER_HEADER=vertebra`, `VERTEBRA_H1_PIPELINE_FLUSH=1`, and `ARG INSTALL_SOURCE=pypi|source`.
- **`R9` Offline Validation Tests, `Makefile` & OKF Knowledge Sync**:
  - Add offline unit tests in `src/py/tests/unit/tools/test_external_bench_drivers.py` and `src/py/tests/unit/tools/test_external_benchmark_submissions.py` verifying driver parity, `ProxyAsyncConfig` SHM lease/DSN handling, HttpArena manifests/profiles/routes/Jinja2 template, Benchmarker v2 `.spec/v2` edge cases, and TFB manifests/Dockerfiles without requiring Docker or PostgreSQL.
  - Add `Makefile` targets (`bench-pg-ablation`, `bench-external-check`)[^makefile] and sync OKF knowledge chapters (`benchmarks-and-free-threaded.md`, `ingress-and-routing.md`).

### Shared Interfaces & `Caller -> Interface -> Collaborator` Map

```text
HTTP Client / Load Driver (oha | h2load | gcannon | zrk | wrk | tfb)
  -> vertebra_http::server::serve_plain (h1_pipeline_flush)
  -> vertebra_http::response::dispatch_request (apply_server_header)
  -> Benchmark App (data_native.py | data_asgi.py | data_rsgi.py | data_wsgi.py | external app.py/server.py)
  -> DataBackend (encode_json_hello | render_fortunes_html | get_worlds | update_worlds | get_fortunes | query_items)
  -> WorldDriver (PostgresWorldDriver | AsyncpgWorldDriver | PsycopgAsyncWorldDriver | SQLSpecWorldDriver [native | upstream | ProxyAsyncConfig SHM] | AdvancedAlchemyWorldDriver | SQLiteWorldDriver)
```

### Non-Goals / Out-of-Scope

- No upstream PRs or forks to archived `TechEmpower/FrameworkBenchmarks`.
- No MySQL, MariaDB, MongoDB, Oracle, MSSQL, or Spanner external benchmark Dockerfiles in this PR.
- No pre-serialized `/json` shortcuts, inline HTML string concatenation on HttpArena `/fortunes`, or `Content-Length` shortcuts that skip reading request bodies.
- No benchmark runtime dependencies or benchmark apps added inside `src/py/vertebra/` wheel payloads.
- No public Zensical documentation pages under `docs/` in this PR.

### Failure Modes & Invariants

- **Default behavior invariant**: When `VERTEBRA_SERVER_HEADER` and `VERTEBRA_H1_PIPELINE_FLUSH` are unset, `ServerConfig` keeps `server_header: None` and `h1_pipeline_flush: false`.
- **Invalid `VERTEBRA_SERVER_HEADER`**: Non-ASCII or CR/LF values log an `eprintln!` warning and keep `server_header = None` without panicking.
- **Third-party DSN safety**: `strip_shm_broker_dsn()` removes any `shm_broker` query parameter before passing DSNs to `asyncpg`, `psycopg`, SQLAlchemy, or upstream SQLSpec configs, while preserving `VTB_BENCH_BROKER_MODE=shm_broker` and `BrokerHostHook` SHM descriptors for `ProxyAsyncConfig`.
- **XSS safety on `/fortunes`**: Internal `render_fortunes_html()` escapes `<`, `>`, `&`, `"`, and `'` via `html.escape(..., quote=True)`, and HttpArena's `vertebra` entry renders through Jinja2 `templates/fortunes.html` with `autoescape=True`.
- **Free-threaded safety**: `asyncpg` and `psycopg[binary]` drivers fail fast with `POSTGRES_BENCH_INSTALL_HINT` if missing or invoked on `>=3.14` free-threaded builds; `vertebra-ft` uses `vertebra-postgres` exclusively.

### Alternatives Considered

| Decision | Selected Approach | Alternative Rejected | Trade-Off (Depth, Locality, Adapters) |
| --- | --- | --- | --- |
| `Server` header injection seam | `apply_server_header` inside `dispatch_request` (`response/mod.rs`) | Add an 8th parameter to `build_response_with_offloads` (`encode.rs`) | High depth, 1 injection call site covering HTTP/1.1, HTTP/2, HTTP/3, static mounts, and errors vs threading an extra parameter through multiple callers. |
| SQLSpec `ProxyAsyncConfig` placement | Internal `pg-ablation` matrix (`8174`, `8175`) alongside native `vertebra-postgres` | External HttpArena `vertebra-sqlspec` entry | Isolates SHM lease coordination vs in-process RPC framing overhead internally while keeping external leaderboard entries on native `vertebra-postgres` and raw `asyncpg`. |
| External submission count | 3 HttpArena entries (`vertebra`, `vertebra-asgi`, `vertebra-grpc`), 1 Benchmarker v2, 3 TFB Dockerfiles | 6 HttpArena entries + 6 TFB Dockerfiles | Cuts duplicated Dockerfiles and maintenance surface in half while keeping distinct leaderboard leagues (framework, ASGI engine, gRPC, free-threaded, SQLSpec) intact. |

## 3. Documentation & OKF Knowledge Plan

Checklist status: `[0/5 files documented]`

| Target File | Planned Update | Owning Task |
| --- | --- | --- |
| `Makefile`[^makefile] | Add `bench-pg-ablation` and `bench-external-check` targets | `ch04:t01` |
| `AGENTS.md` | Sync Quick Verification Commands with `bench-pg-ablation` and `bench-external-check` | `ch04:t02` |
| `.agents/bundles/knowledge/workflow.md` | Sync canonical `Makefile` target listing with `bench-pg-ablation` and `bench-external-check` | `ch04:t02` |
| `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` | Document `psycopg[binary,pool]`, `asyncpg`/`psycopg`/SQLSpec `ProxyAsyncConfig` SHM ablation adapters, `/fortunes`/`/async-db` endpoints, `8171`–`8175` targets, and `tools/benchmarks/external/` packages | `ch04:t02` |
| `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md` | Document `ServerConfig.server_header` (`VERTEBRA_SERVER_HEADER`), `dispatch_request` header injection, and `h1_pipeline_flush` (`VERTEBRA_H1_PIPELINE_FLUSH`) | `ch04:t02` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Chapter | Task(s) | Verification |
| --- | --- | --- | --- |
| `R1` Opt-in `server_header` & `h1_pipeline_flush` | `ch01-http-ingress-and-pg-drivers` | `ch01:t01` | `cargo test -p vertebra-http --lib` |
| `R2` Models, XSS HTML, DSN sanitizer, `fortune`/`items` seeders | `ch01-http-ingress-and-pg-drivers` | `ch01:t02`, `ch01:t04` | `test_external_bench_drivers.py` |
| `R3` `AsyncpgWorldDriver`, `PsycopgAsyncWorldDriver`, SQLSpec `ProxyAsyncConfig` SHM & ORM parity | `ch01-http-ingress-and-pg-drivers` | `ch01:t03`, `ch01:t05`, `ch01:t04` | `test_external_bench_drivers.py` |
| `R4` Dynamic `/json` (including `data_frameworks.py`), `/plaintext`, `/fortunes`, `/async-db` | `ch02-benchmark-endpoints-and-matrix` | `ch02:t01`, `ch02:t03` | `test_data_apps_native.py`, `test_data_apps_gateways.py`, `test_data_apps_frameworks.py` |
| `R5` Ablation scenarios, 5 SHM targets (`8171`–`8175`), `pg-ablation` CLI | `ch02-benchmark-endpoints-and-matrix` | `ch02:t02`, `ch02:t03` | `test_matrix_targets_and_scenarios.py`, `test_cli_matrix_filters.py` |
| `R6` Lean HttpArena 3-entry package (`vertebra`, `vertebra-asgi`, `vertebra-grpc`) | `ch03-external-submission-packages` | `ch03:t01`, `ch03:t05`, `ch03:t04` | `test_external_benchmark_submissions.py` |
| `R7` The Benchmarker v2 port `3000` package | `ch03-external-submission-packages` | `ch03:t02`, `ch03:t04` | `test_external_benchmark_submissions.py` |
| `R8` Lean local archived TFB 3-Dockerfile suite | `ch03-external-submission-packages` | `ch03:t03`, `ch03:t04` | `test_external_benchmark_submissions.py` |
| `R9` `Makefile` targets & OKF knowledge sync | `ch04-makefile-docs-and-okf-sync` | `ch04:t01`, `ch04:t02` | `make lint-all`, `make bench-external-check`, `bb okf validate` |

## 5. Implementation Plan

### Chapters

- [ ] `ch01-http-ingress-and-pg-drivers` — Opt-in HTTP ingress headers/pipelining, benchmark models, 9-column `items` and `fortune` seeders, `AsyncpgWorldDriver`/`PsycopgAsyncWorldDriver`, and SQLSpec `ProxyAsyncConfig` SHM parity (chapters/ch01-http-ingress-and-pg-drivers/spec.md)
- [ ] `ch02-benchmark-endpoints-and-matrix` — Dynamic `/json`, `/plaintext`, `/fortunes`, `/async-db` across native/ASGI/RSGI/WSGI/framework apps plus 5 SHM PostgreSQL ablation targets (`8171`–`8175`) and `pg-ablation` preset (chapters/ch02-benchmark-endpoints-and-matrix/spec.md)
- [ ] `ch03-external-submission-packages` — Lean PR-ready external packages for HttpArena (3 entries), The Benchmarker v2 (1 entry), and local archived TFB (3 Dockerfiles) plus offline contract tests (chapters/ch03-external-submission-packages/spec.md)
- [ ] `ch04-makefile-docs-and-okf-sync` — `Makefile` targets, OKF knowledge updates, and full PR checks (chapters/ch04-makefile-docs-and-okf-sync/spec.md)

### Chapter / Phase Recovery Checkpoint

During `ch01` and `ch02`, run the chapter-local checkpoints listed in each chapter spec (`< 60s`). Once `ch03` creates `test_external_benchmark_submissions.py`, run the combined fast suite across all chapters (`< 60s`):

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --lib && uv run --no-sync pytest src/py/tests/unit/tools/test_external_bench_drivers.py src/py/tests/unit/tools/test_data_apps_native.py src/py/tests/unit/tools/test_data_apps_gateways.py src/py/tests/unit/tools/test_data_apps_frameworks.py src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py src/py/tests/unit/tools/test_cli_matrix_filters.py src/py/tests/unit/tools/test_external_benchmark_submissions.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

`external-benchmarks-suite` is in `state: planned` (`plan_revision: 4`, `status: stable`, `plan_commit: 5a018240`) across 4 chapters and 15 tasks. No implementation tasks have started; execution awaits branch creation from `main`.
