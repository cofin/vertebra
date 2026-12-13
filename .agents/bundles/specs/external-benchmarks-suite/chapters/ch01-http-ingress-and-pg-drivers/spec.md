---
type: Spec
kind: Spec
parent_prd: null
parent_flow: external-benchmarks-suite
chapter_id: ch01-http-ingress-and-pg-drivers
title: "Chapter 01: HTTP Ingress Benchmark Controls, Seeders & PostgreSQL Driver Parity"
description: "Add opt-in VERTEBRA_SERVER_HEADER and VERTEBRA_H1_PIPELINE_FLUSH to vertebra-http, FortuneRow/AsyncDbItem models and XSS-escaped HTML rendering in _data_backend.py, fortune/items seeders, and full AsyncpgWorldDriver/PsycopgAsyncWorldDriver parity across Postgres, SQLite, SQLSpec, and Advanced Alchemy."
status: stable
state: planned
planning_status: complete
depends_on_chapters: []
replan_trigger: null
current_task: "ch01:t01"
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
  - http-ingress
  - postgres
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
  - id: http-encode
    resource: repo:src/rs/vertebra-http/src/response/encode.rs::build_response_with_offloads
    title: "HTTP response assembly and offload headers"
  - id: http-response
    resource: repo:src/rs/vertebra-http/src/response/mod.rs::handle_with_peer_shard
    title: "Request dispatch calling build_response_with_offloads"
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
    title: "Native PostgreSQL and Psycopg/asyncpg WorldDrivers"
  - id: db-sqlite
    resource: repo:tools/benchmarks/apps/db/sqlite.py::SQLiteWorldDriver
    title: "SQLite WorldDriver implementations"
  - id: db-orm
    resource: repo:tools/benchmarks/apps/_db_orm_drivers.py::SQLSpecWorldDriver
    title: "SQLSpec and Advanced Alchemy WorldDrivers"
---

# Chapter 01: HTTP Ingress Benchmark Controls, Seeders & PostgreSQL Driver Parity

<!-- truth: start -->
- `ServerConfig` adds `server_header: Option<HeaderValue>` (`VERTEBRA_SERVER_HEADER`, default `None`) and `h1_pipeline_flush: bool` (`VERTEBRA_H1_PIPELINE_FLUSH`, default `false`); unset defaults preserve exact production behavior.
- `build_response_with_offloads` appends `header::SERVER` only when `server_header` is `Some` and the handler did not already emit a `Server` header.
- `_data_backend.py` defines `HelloMessage`, `FortuneRow`, `AsyncDbItem`, `encode_json_hello()`, `render_fortunes_html()` (strict `html.escape(..., quote=True)`), and `VALID_DB_ADAPTERS` including `"asyncpg"` and `"psycopg"`.
- `db/seed.py` seeds `fortune` (12 TFB rows or 200 HttpArena rows) and `items` (100 rows) idempotently under advisory locks; all `WorldDriver` implementations support `fetch_fortunes_*` and `query_items_*`.
- `AsyncpgWorldDriver` and `PsycopgAsyncWorldDriver` isolate `asyncpg` and `psycopg` async pools cleanly while `PostgresWorldDriver` remains the native `vertebra-postgres` + SHM broker implementation.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Chapter 01 delivers `R1`, `R2`, and `R3` from the root spec[^root-spec]: opt-in Rust ingress controls for external benchmark compliance and complete PostgreSQL/SQLite/ORM driver parity across `/json`, `/fortunes`, and `/async-db`.

## 2. Requirements, Concrete Contracts & Architecture

### Concrete Contracts

- **Rust `ServerConfig` (`src/rs/vertebra-http/src/config/mod.rs`)**[^http-config]:
  - Fields: `pub server_header: Option<http::HeaderValue>` (default `None`) and `pub h1_pipeline_flush: bool` (default `false`).
  - `from_env` reads `VERTEBRA_SERVER_HEADER` (trim; non-empty parsed via `HeaderValue::from_str`; invalid value warns to `stderr` and keeps `None`) and `VERTEBRA_H1_PIPELINE_FLUSH` (`env_flag`).
- **Rust `ServerState` & `build_response_with_offloads` (`server.rs`, `response/encode.rs`, `response/mod.rs`)**[^http-server][^http-encode][^http-response]:
  - `ServerState` caches `pub server_header: Option<HeaderValue>`.
  - `build_response_with_offloads(..., server_header: Option<&HeaderValue>)` appends `header::SERVER` when `server_header` is `Some(val)` and `!response.headers().contains_key(header::SERVER)`.
  - `serve_plain` passes `state.config.h1_pipeline_flush` to `.pipeline_flush(...)` and `configure_auto_builder(&state.config, state.config.h1_pipeline_flush)`.
- **Benchmark Data Models & Helpers (`tools/benchmarks/apps/_data_backend.py`)**[^data-backend]:
  - `HelloMessage(msgspec.Struct, frozen=True, gc=False)`: `message: str = "Hello, World!"`
  - `FortuneRow(msgspec.Struct, frozen=True, gc=False)`: `id: int`, `message: str`
  - `AsyncDbItem(msgspec.Struct, frozen=True, gc=False)`: `id: int`, `name: str`, `category: str`, `price: int`, `quantity: int`
  - `encode_json_hello() -> bytes`: instantiates `HelloMessage()` and returns `vertebra.utils.serializers.encode_json_bytes(...)`.
  - `render_fortunes_html(rows: Sequence[FortuneRow]) -> bytes`: appends `FortuneRow(id=0, message="Additional fortune added at request time.")`, sorts by `row.message`, escapes `row.message` via `html.escape(..., quote=True)`, and encodes UTF-8 HTML.
  - `DataBackendConfig.server_header: str = ""` loaded from `VTB_BENCH_SERVER_HEADER`.
  - `VALID_DB_ADAPTERS = frozenset({"native", "asyncpg", "psycopg", "sqlspec", "advanced_alchemy", "stdlib"})`.
  - `DataBackend` adds `get_fortunes_sync()`, `get_fortunes()`, `query_items_sync(min_price, max_price, limit)`, and `query_items(min_price, max_price, limit)` with deterministic in-memory fallbacks.
- **Seeders & `WorldDriver` (`tools/benchmarks/apps/db/seed.py`, `core.py`, `postgres.py`, `sqlite.py`, `_db_orm_drivers.py`)**[^db-core][^db-seed][^db-postgres][^db-sqlite][^db-orm]:
  - `seed.py` exposes `fortune_seed_rows(count: int = 12)` (12 canonical TFB fortunes including XSS `<script>` test row when `count == 12`, or 200 deterministic rows when `count == 200`), `item_seed_rows(count: int = 100)`, and idempotent SQLite + PostgreSQL seeding functions.
  - `WorldDriver` adds `fetch_fortunes_sync`, `fetch_fortunes_async`, `query_items_sync`, and `query_items_async`.
  - `db/postgres.py` exposes `PostgresWorldDriver`, `AsyncpgWorldDriver`, `PsycopgAsyncWorldDriver`, and `PsycopgWorldDriver`.

### Non-Goals / Out-of-Scope

- No HTTP handler routing changes in `tools/benchmarks/apps/data_*.py` (owned by Chapter 02).
- No Dockerfiles or external benchmark manifests (owned by Chapter 03).

### Failure Modes & Invariants

- Unset `VERTEBRA_SERVER_HEADER` / `VERTEBRA_H1_PIPELINE_FLUSH` must leave default `ServerConfig` behavior identical to `main`.
- `AsyncpgWorldDriver` and `PsycopgAsyncWorldDriver` must raise actionable `RuntimeError` with `POSTGRES_BENCH_INSTALL_HINT` when optional packages are missing or run on unsupported `<3.14` / free-threaded interpreters.
- All `fortune` message strings containing `<`, `>`, `&`, `"`, or `'` must be escaped before byte emission.

## 3. Documentation & OKF Knowledge Plan

No external Markdown docs edited directly in Chapter 01; Rust ingress (`VERTEBRA_SERVER_HEADER`, `VERTEBRA_H1_PIPELINE_FLUSH`) and driver additions are documented in Chapter 04 (`ch04:t01`, `ch04:t02`).

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Files / Tests |
| --- | --- | --- |
| `R1` Opt-in `server_header` & `h1_pipeline_flush` | `ch01:t01` | `config/mod.rs`, `response/encode.rs`, `response/mod.rs`, `server.rs`, `config/tests.rs` |
| `R2` Models, XSS HTML, `fortune`/`items` seed, `DataBackend` | `ch01:t02` | `_data_backend.py`, `db/core.py`, `db/seed.py` |
| `R3` `AsyncpgWorldDriver`, `PsycopgAsyncWorldDriver`, ORM & SQLite | `ch01:t03` | `db/postgres.py`, `db/sqlite.py`, `_db_orm_drivers.py` |
| `R2` + `R3` Offline unit verification | `ch01:t04` | `test_external_bench_drivers.py` |

## 5. Implementation Plan

- [ ] `ch01:t01` — Add opt-in `server_header` and `h1_pipeline_flush` to `vertebra-http` (tasks/t01-http-server-header-and-pipeline-flush.md)
- [ ] `ch01:t02` — Add `HelloMessage`, `FortuneRow`, `AsyncDbItem`, `fortune`/`items` seeders, and `DataBackend` methods (tasks/t02-fortune-items-seed-and-backend.md)
- [ ] `ch01:t03` — Implement `AsyncpgWorldDriver`, `PsycopgAsyncWorldDriver`, and `fortune`/`items` parity across all `WorldDriver`s (tasks/t03-postgres-drivers-native-asyncpg-psycopg.md)
- [ ] `ch01:t04` — Add offline unit tests for drivers, seeders, XSS escaping, and `DataBackend` (tasks/t04-ch01-driver-backend-unit-tests.md)

### Chapter Recovery Checkpoint (`< 60s`)

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --lib && uv run --no-sync pytest src/py/tests/unit/tools/test_external_bench_drivers.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

Chapter 01 is `state: planned`; all four tasks are `pending`. `ch01:t01` and `ch01:t02` touch disjoint Rust and Python files and can execute in parallel, followed by `ch01:t03` and `ch01:t04`.

[^root-spec]: `.agents/bundles/specs/external-benchmarks-suite/spec.md` — Root specification for `external-benchmarks-suite`.
[^http-config]: `src/rs/vertebra-http/src/config/mod.rs::ServerConfig` — Rust HTTP server configuration and env parsing.
[^http-server]: `src/rs/vertebra-http/src/server.rs::serve_plain` — Hyper 1.x HTTP/1.1 builder and `ServerState`.
[^http-encode]: `src/rs/vertebra-http/src/response/encode.rs::build_response_with_offloads` — HTTP response assembly and offload headers.
[^http-response]: `src/rs/vertebra-http/src/response/mod.rs::handle_with_peer_shard` — Request dispatch calling `build_response_with_offloads`.
[^data-backend]: `tools/benchmarks/apps/_data_backend.py::DataBackend` — Shared benchmark backend and query helpers.
[^db-core]: `tools/benchmarks/apps/db/core.py::WorldDriver` — Benchmark database driver protocol and factory.
[^db-seed]: `tools/benchmarks/apps/db/seed.py::seed_postgres_world_async` — Idempotent SQLite and PostgreSQL seeders.
[^db-postgres]: `tools/benchmarks/apps/db/postgres.py::PostgresWorldDriver` — Native PostgreSQL and Psycopg/asyncpg `WorldDriver`s.
[^db-sqlite]: `tools/benchmarks/apps/db/sqlite.py::SQLiteWorldDriver` — SQLite `WorldDriver` implementations.
[^db-orm]: `tools/benchmarks/apps/_db_orm_drivers.py::SQLSpecWorldDriver` — SQLSpec and Advanced Alchemy `WorldDriver`s.
