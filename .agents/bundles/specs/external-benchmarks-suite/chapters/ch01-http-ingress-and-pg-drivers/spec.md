---
type: Spec
kind: Spec
parent_prd: null
parent_flow: external-benchmarks-suite
chapter_id: ch01-http-ingress-and-pg-drivers
title: "Chapter 01: HTTP Ingress Benchmark Controls, Seeders & PostgreSQL / SQLSpec SHM Parity"
description: "Add opt-in VERTEBRA_SERVER_HEADER and VERTEBRA_H1_PIPELINE_FLUSH to vertebra-http, benchmark models and XSS-escaped HTML rendering in _data_backend.py, 9-column items and 12/200 fortune seeders, strip_shm_broker_dsn, AsyncpgWorldDriver/PsycopgAsyncWorldDriver, and SQLSpec ProxyAsyncConfig SHM broker parity."
status: stable
state: planned
planning_status: complete
depends_on_chapters: []
replan_trigger: null
current_task: "ch01:t01"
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
  - http-ingress
  - postgres
  - sqlspec
  - benchmarks
  - drivers
sources:
  - id: root-spec
    resource: repo:.agents/bundles/specs/external-benchmarks-suite/spec.md
    title: "Root specification for external-benchmarks-suite"
  - id: http-config
    resource: repo:src/rs/vertebra-http/src/config/mod.rs::ServerConfig
    title: "Rust HTTP server configuration and env parsing"
  - id: http-server
    resource: repo:src/rs/vertebra-http/src/server.rs::serve_plain
    title: "Hyper 1.x HTTP/1.1 builder and ServerState"
  - id: http-dispatch
    resource: repo:src/rs/vertebra-http/src/response/mod.rs::dispatch_request
    title: "Unified HTTP/1.1, HTTP/2, and HTTP/3 request dispatch path"
  - id: data-backend
    resource: repo:tools/benchmarks/apps/_data_backend.py::DataBackend
    title: "Shared benchmark backend and query helpers"
  - id: db-core
    resource: repo:tools/benchmarks/apps/db/core.py::WorldDriver
    title: "Benchmark database driver protocol and factory"
  - id: db-seed
    resource: repo:tools/benchmarks/apps/db/seed.py::seed_postgres_world_async
    title: "Idempotent SQLite and PostgreSQL seeders"
  - id: db-postgres
    resource: repo:tools/benchmarks/apps/db/postgres.py::PostgresWorldDriver
    title: "Native PostgreSQL, asyncpg, and psycopg WorldDrivers"
  - id: db-sqlite
    resource: repo:tools/benchmarks/apps/db/sqlite.py::SQLiteWorldDriver
    title: "SQLite WorldDriver implementations"
  - id: db-orm
    resource: repo:tools/benchmarks/apps/_db_orm_drivers.py::SQLSpecWorldDriver
    title: "SQLSpec and Advanced Alchemy WorldDrivers"
  - id: sqlspec-proxy
    resource: repo:src/py/vertebra/extensions/sqlspec/plugin.py::ProxyAsyncConfig
    title: "SQLSpec SHM broker proxy config"
---

# Chapter 01: HTTP Ingress Benchmark Controls, Seeders & PostgreSQL / SQLSpec SHM Parity

<!-- truth: start -->
- `ServerConfig` adds `server_header: Option<HeaderValue>` (`VERTEBRA_SERVER_HEADER`, default `None`) and `h1_pipeline_flush: bool` (`VERTEBRA_H1_PIPELINE_FLUSH`, default `false`); unset defaults preserve production behavior.
- `apply_server_header` inside `dispatch_request` (`src/rs/vertebra-http/src/response/mod.rs`) appends `header::SERVER` across HTTP/1.1, HTTP/2, and HTTP/3 only when `server_header` is `Some` and the handler did not already set a `Server` header.
- `_data_backend.py` defines `HelloMessage`, `FortuneRow`, `AsyncDbRating`, `AsyncDbItem` (9-column HttpArena schema), `AsyncDbResponse`, `encode_json_hello()`, `render_fortunes_html()`, `VALID_DB_ADAPTERS` (`"asyncpg"`, `"psycopg"`), and `VALID_DB_ADAPTER_FLAVORS` (`"upstream_asyncpg"`, `"upstream_psycopg"`).
- `pyproject.toml` updates `postgres-bench` to `psycopg[binary,pool]>=3.2,<3.4; python_version < '3.14'` (and relocks `uv.lock`) so `psycopg_pool` installs cleanly; `db/seed.py` seeds `fortune` (`12` or `200` rows) and 9-column `items` (`100` rows) idempotently, and `db/core.py` adds `strip_shm_broker_dsn()`.
- `AsyncpgWorldDriver` and `PsycopgAsyncWorldDriver` isolate raw `asyncpg` and `psycopg` pools, while `SQLSpecWorldDriver` adds `"upstream_asyncpg"` and `"upstream_psycopg"` flavors wrapped in `ProxyAsyncConfig` / `ProxySyncConfig` whenever `broker_mode == "shm_broker"`.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Chapter 01 delivers `R1`, `R2`, and `R3` from the root spec[^root-spec]: opt-in Rust ingress controls, shared benchmark models and seeders, isolated raw PostgreSQL drivers, and SQLSpec SHM broker proxy parity across `asyncpg` and `psycopg`.

## 2. Requirements, Concrete Contracts & Architecture

### Concrete Contracts

- **Rust `ServerConfig` (`src/rs/vertebra-http/src/config/mod.rs`)**[^http-config]:
  - Add `pub server_header: Option<http::HeaderValue>` (default `None`) and `pub h1_pipeline_flush: bool` (default `false`).
  - `from_env` reads `VERTEBRA_SERVER_HEADER` (trimmed; non-empty parsed via `HeaderValue::from_str`; invalid value logs a warning to `stderr` and keeps `None`) and `VERTEBRA_H1_PIPELINE_FLUSH` (`env_flag`).
- **Rust `ServerState` & `dispatch_request` (`src/rs/vertebra-http/src/server.rs`, `src/rs/vertebra-http/src/response/mod.rs`)**[^http-server][^http-dispatch]:
  - `ServerState` caches `pub server_header: Option<HeaderValue>` from `config.server_header.clone()`.
  - Add `pub(crate) fn apply_server_header(headers: &mut HeaderMap, server_header: Option<&HeaderValue>)` in `response/mod.rs` and invoke it inside `dispatch_request` right beside `Alt-Svc` injection so HTTP/1.1, HTTP/2, HTTP/3, static assets, and error responses all share one single header injection path without modifying `build_response_with_offloads`.
  - `serve_plain` passes `state.config.h1_pipeline_flush` to `.pipeline_flush(...)` and to cleartext `configure_auto_builder(&state.config, state.config.h1_pipeline_flush)`.
- **Benchmark Models & Helpers (`tools/benchmarks/apps/_data_backend.py`)**[^data-backend]:
  - `HelloMessage(msgspec.Struct, frozen=True, gc=False)`: `message: str = "Hello, World!"`.
  - `FortuneRow(msgspec.Struct, frozen=True, gc=False)`: `id: int`, `message: str`.
  - `AsyncDbRating(msgspec.Struct, frozen=True, gc=False)`: `score: float`, `count: int`.
  - `AsyncDbItem(msgspec.Struct, frozen=True)`: `id: int`, `name: str`, `category: str`, `price: int`, `quantity: int`, `active: bool`, `tags: list[str]`, `rating: AsyncDbRating` (omit `gc=False` because `tags` holds a `list[str]`).
  - `AsyncDbResponse(msgspec.Struct, frozen=True)`: `items: list[AsyncDbItem]`, `count: int`.
  - `encode_json_hello() -> bytes`: instantiates `HelloMessage()` and returns `vertebra.utils.serializers.encode_json_bytes(...)`.
  - `render_fortunes_html(rows: Sequence[FortuneRow]) -> bytes`: appends `FortuneRow(id=0, message="Additional fortune added at request time.")`, sorts ordinally by `row.message`, escapes `row.message` via `html.escape(..., quote=True)`, and encodes UTF-8 HTML.
  - `DataBackendConfig.server_header: str = ""` loaded from `VTB_BENCH_SERVER_HEADER`.
  - `VALID_DB_ADAPTERS = frozenset({"native", "asyncpg", "psycopg", "sqlspec", "advanced_alchemy", "stdlib"})`.
  - `VALID_DB_ADAPTER_FLAVORS = frozenset({"vertebra", "upstream", "upstream_asyncpg", "upstream_psycopg"})`.
  - `DataBackend` adds `get_fortunes_sync()`, `get_fortunes()`, `query_items_sync(min_price, max_price, limit)`, and `query_items(min_price, max_price, limit)` with fixed in-memory fixtures.
- **Seeders, DSN Sanitizer & `WorldDriver` (`tools/benchmarks/apps/db/seed.py`, `core.py`, `postgres.py`, `sqlite.py`)**[^db-core][^db-seed][^db-postgres][^db-sqlite]:
  - `db/seed.py` exposes `fortune_seed_rows(count: int = 12)` (12 canonical TFB fortunes including the `<script>` XSS row, or 200 HttpArena rows matching `pgdb-seed.sql`), `item_seed_rows(count: int = 100)` (9 columns: `id`, `name`, `category`, `price`, `quantity`, `active`, `tags`, `rating_score`, `rating_count`), and idempotent SQLite (`tags TEXT` JSON) + PostgreSQL (`tags JSONB`) advisory-locked seeders.
  - `db/core.py` adds `strip_shm_broker_dsn(dsn: str) -> str` removing any `shm_broker` query parameter from PostgreSQL URIs while preserving other parameters, extends `WorldDriver` with `fetch_fortunes_sync`, `fetch_fortunes_async`, `query_items_sync`, and `query_items_async` (`limit` clamped `[1, 50]`, default `50`), and routes `"asyncpg"` -> `AsyncpgWorldDriver` and `"psycopg"` -> `PsycopgAsyncWorldDriver` in `tools/benchmarks/apps/db/core.py::build_world_driver`.
  - `db/postgres.py` exposes `PostgresWorldDriver`, `AsyncpgWorldDriver`, `PsycopgAsyncWorldDriver`, and `PsycopgWorldDriver`; `db/sqlite.py` extends `SQLiteWorldDriver` and `Sqlite3WorldDriver` with `fortune` and 9-column `items` seeding and queries.
- **SQLSpec SHM Proxy & ORM Drivers (`tools/benchmarks/apps/_db_orm_drivers.py`)**[^db-orm][^sqlspec-proxy]:
  - `SQLSpecWorldDriver` recognizes `flavor` values `"vertebra"`, `"upstream"` / `"upstream_asyncpg"`, and `"upstream_psycopg"`:
    - `"vertebra"`: `PostgresAsyncConfig` / `PostgresSyncConfig` (unchanged behavior + `fortune`/`items` methods).
    - `"upstream"` / `"upstream_asyncpg"`: `sqlspec.adapters.asyncpg.AsyncpgConfig` with `strip_shm_broker_dsn(self.db_target)`. When `self.share_pool` (`broker_mode == "shm_broker"`), wraps the config in `ProxyAsyncConfig(upstream_cfg, broker=async_broker)` with `resolve_async_broker_transport(...)` (and `ProxySyncConfig` with `PsycopgSyncConfig` on sync).
    - `"upstream_psycopg"`: `sqlspec.adapters.psycopg.PsycopgAsyncConfig` / `PsycopgSyncConfig` with `strip_shm_broker_dsn(self.db_target)` and `%s` placeholders for both sync and async. When `self.share_pool`, wraps in `ProxyAsyncConfig(upstream_cfg, broker=async_broker)` / `ProxySyncConfig(upstream_cfg, broker=broker)`.
    - Async methods widen `ensure_task_context()` checks to `self.flavor != "vertebra"`. `aclose()` awaits `cfg.provider.close()`, `cfg._close_pool()` / `close_pool()`, and `async_broker.close()` when present.
  - `AdvancedAlchemyWorldDriver` adds `FortuneModel` and 9-column `ItemModel` mappings, strips `shm_broker` for upstream URLs, and implements `fetch_fortunes_*` and `query_items_*`.

### Non-Goals / Out-of-Scope

- No HTTP handler routing changes in `tools/benchmarks/apps/data_*.py` (owned by Chapter 02).
- No Dockerfiles or external benchmark manifests (owned by Chapter 03).

### Failure Modes & Invariants

- Unset `VERTEBRA_SERVER_HEADER` / `VERTEBRA_H1_PIPELINE_FLUSH` leaves `ServerConfig` defaults identical to `main`.
- `AsyncpgWorldDriver`, `PsycopgAsyncWorldDriver`, and upstream `SQLSpecWorldDriver` raise actionable `RuntimeError` citing `POSTGRES_BENCH_INSTALL_HINT` when optional packages are missing or invoked on `>=3.14` free-threaded builds.
- Third-party drivers (`asyncpg`, `psycopg`, SQLAlchemy upstream, SQLSpec `AsyncpgConfig`/`PsycopgAsyncConfig`) never receive `?shm_broker=true` in their connection URI.
- All `fortune` message strings containing `<`, `>`, `&`, `"`, or `'` are escaped before byte emission.

## 3. Documentation & OKF Knowledge Plan

No external Markdown docs are edited in Chapter 01; Rust ingress controls and driver/proxy additions are documented in Chapter 04 (`ch04:t01`, `ch04:t02`).

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Files / Tests |
| --- | --- | --- |
| `R1` Opt-in `server_header` & `h1_pipeline_flush` | `ch01:t01` | `config/mod.rs`, `response/mod.rs`, `server.rs`, `config/tests.rs` |
| `R2` Models, XSS HTML, DSN sanitizer, `fortune`/`items` seeders | `ch01:t02` | `_data_backend.py`, `db/core.py`, `db/seed.py` |
| `R3` `AsyncpgWorldDriver`, `PsycopgAsyncWorldDriver`, `psycopg[binary,pool]`, SQLite & Postgres parity | `ch01:t03` | `pyproject.toml`, `uv.lock`, `db/postgres.py`, `db/sqlite.py` |
| `R3` SQLSpec `ProxyAsyncConfig` SHM proxy & Advanced Alchemy parity | `ch01:t05` | `_db_orm_drivers.py` |
| `R2` + `R3` Offline unit verification | `ch01:t04` | `test_external_bench_drivers.py` |

## 5. Implementation Plan

- [ ] `ch01:t01` — Add opt-in `server_header` and `h1_pipeline_flush` to `vertebra-http` (tasks/t01-http-server-header-and-pipeline-flush.md)
- [ ] `ch01:t02` — Add benchmark models, XSS HTML renderer, DSN sanitizer, and 9-column `items`/`fortune` seeders (tasks/t02-fortune-items-seed-and-backend.md)
- [ ] `ch01:t03` — Implement `AsyncpgWorldDriver`, `PsycopgAsyncWorldDriver`, and `fortune`/`items` parity across Postgres and SQLite drivers (tasks/t03-postgres-drivers-native-asyncpg-psycopg.md)
- [ ] `ch01:t05` — Extend `SQLSpecWorldDriver` with `ProxyAsyncConfig` SHM broker support (`asyncpg` and `psycopg`) and ORM `fortune`/`items` parity (tasks/t05-sqlspec-shm-proxy-and-orm-drivers.md)
- [ ] `ch01:t04` — Add offline unit tests for drivers, SQLSpec SHM proxy, seeders, XSS escaping, and `DataBackend` (tasks/t04-ch01-driver-backend-unit-tests.md)

### Chapter Recovery Checkpoint (`< 60s`)

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --lib && uv run --no-sync pytest src/py/tests/unit/tools/test_external_bench_drivers.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

Chapter 01 is `state: planned`; all five tasks are `pending`. `ch01:t01` and `ch01:t02` edit separate Rust and Python files and run in parallel, followed by `ch01:t03` and `ch01:t05` in parallel on separate driver files, then `ch01:t04`.
