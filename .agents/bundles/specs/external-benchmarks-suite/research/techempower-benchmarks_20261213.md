---
type: Research
research_id: "techempower-benchmarks-20261213"
title: "Primary-Source Audit: TechEmpower Framework Benchmarks Status, Requirements, and Active Alternatives"
description: "Verified status of TechEmpower FrameworkBenchmarks (archived March 24, 2026), its submission and test contract, Vertebra compliance gaps, PostgreSQL driver ablation options, and recommended external benchmark targets (HttpArena and The Benchmarker)."
scope: integration
status: stable
state: promoted
promoted_to: external-benchmarks-suite
tags:
  - research
  - benchmarks
  - techempower
  - http-arena
  - web-frameworks
generated:
  by: flow/0.26.0
  at: "2026-12-13T15:50:00Z"
verified:
  - by: agent:researcher
    at: "2026-12-13T15:50:00Z"
sources:
  - id: tfb-sunset
    resource: https://github.com/TechEmpower/FrameworkBenchmarks/issues/10932
    title: "TechEmpower FrameworkBenchmarks sunset and archive announcement (March 24, 2026)"
  - id: tfb-round23
    resource: https://www.techempower.com/benchmarks/
    title: "TechEmpower Round 23 final official release (February 24, 2025)"
  - id: tfb-wiki-tests
    resource: https://github.com/TechEmpower/FrameworkBenchmarks/wiki/Project-Information-Framework-Tests-Overview
    title: "Official TFB test types, headers, and verification rules"
  - id: tfb-wiki-add
    resource: https://github.com/TechEmpower/FrameworkBenchmarks/wiki/Development-How-To-Add-Frameworks-or-Tests
    title: "Official TFB submission layout, benchmark_config.json, Dockerfile, and tfb --mode verify rules"
  - id: http-arena
    resource: https://github.com/http-arena/HttpArena
    title: "HttpArena repository, profiles (HTTP/1.1, TLS, h2c, HTTP/2, HTTP/3, WS, gRPC, PostgreSQL), meta.json, and validate.sh/benchmark.sh rules"
  - id: benchmarker
    resource: https://github.com/the-benchmarker/web-frameworks
    title: "The Benchmarker repository, mandatory v2 contract (port 3000, 6 routes), config.yaml, and Cucumber verification"
  - id: hyper-date
    resource: https://docs.rs/hyper/latest/hyper/server/conn/http1/struct.Builder.html#method.auto_date_header
    title: "Hyper 1.x auto_date_header default (true)"
  - id: src-server-rs
    resource: repo:src/rs/vertebra-http/src/server.rs::serve_plain
    title: "Hyper 1.x http1::Builder configuration (keep_alive(true), pipeline_flush(false))"
  - id: src-encode-rs
    resource: repo:src/rs/vertebra-http/src/response/encode.rs::build_response_with_offloads
    title: "Response header assembly (no automatic Server header)"
  - id: src-cargo-toml
    resource: repo:src/rs/Cargo.toml
    title: "Workspace hyper = \"1\" dependency and 21 Rust crates"
  - id: src-pyproject-toml
    resource: repo:pyproject.toml
    title: "vertebra-core packaging, postgres-bench <3.14 gate, and optional extras"
  - id: src-data-native
    resource: repo:tools/benchmarks/apps/data_native.py::create_native_data_app
    title: "Existing native TechEmpower-style benchmark endpoints"
  - id: src-db-postgres
    resource: repo:tools/benchmarks/apps/db/postgres.py::PostgresWorldDriver
    title: "Native PostgreSQL WorldDriver and PsycopgWorldDriver (psycopg sync + asyncpg lazy async)"
  - id: src-db-orm
    resource: repo:tools/benchmarks/apps/_db_orm_drivers.py::SQLSpecWorldDriver
    title: "SQLSpec and Advanced Alchemy PostgreSQL WorldDrivers"
  - id: src-scenarios
    resource: repo:tools/benchmarks/scenarios.py::SCENARIOS
    title: "Internal benchmark scenario catalog"
  - id: src-targets
    resource: repo:tools/benchmarks/targets.py::ALL_TARGETS
    title: "Internal server target matrix (embedded, SHM, free-threaded, ASGI/RSGI/WSGI, gRPC)"
---

# Primary-Source Audit: TechEmpower Framework Benchmarks Status, Requirements, and Active Alternatives

<!-- truth: start -->
- TechEmpower `FrameworkBenchmarks` is **no longer running**: `TechEmpower/FrameworkBenchmarks` was archived read-only on March 24, 2026 (`#10932`), Round 23 (February 24, 2025) was the final official round, and no Round 24 or upstream PRs are accepted.
- Active external replacements accepting PRs in 2026: **HttpArena** (`http-arena/HttpArena`, primary target covering HTTP/1.1, TLS, h2c, HTTP/2, HTTP/3, WS, gRPC, and PostgreSQL sidecars across `frameworks` and `engines` leagues) and **The Benchmarker** (`the-benchmarker/web-frameworks`, secondary v2 contract on port `3000` with 6 routes).
- TFB's archived `tfb` Docker harness remains runnable locally for Round 23 comparisons, requiring `frameworks/Python/<name>/` (`benchmark_config.json`, `<test>.dockerfile`, `tfb --mode verify`), mandatory `Date` (Hyper 1.x `auto_date_header(true)`) and `Server` headers (opt-in in `vertebra-http`), no compression, dynamic per-request JSON, and XSS-escaped `/fortunes`.
- Existing `tools/benchmarks/apps/data_native.py` covers `/db`, `/queries`, `/updates`, and `/cached-queries` but returns pre-encoded `JSON_HELLO_PAYLOAD` on `/json` (disallowed by TFB and HttpArena) and omits `/fortunes` and `/async-db`.
- Full PostgreSQL ablation matrix spans `vertebra-postgres` (flagship + SHM broker + free-threaded `3.14t`/`3.15t`), `asyncpg` (GIL `<3.14` apples-to-apples engine/driver comparator), `psycopg` sync/async (`<3.14`), `SQLSpec`, and `Advanced Alchemy` (`+vtb_async`).
<!-- truth: end -->

## 1. Current Status of TechEmpower Framework Benchmarks

Confidence: **High**.

TechEmpower `FrameworkBenchmarks` is **discontinued** and no longer accepts new submissions or runs official rounds[^tfb-sunset].

- **Sunset and archival:** On March 24, 2026, TechEmpower officially sunset the project and archived `TechEmpower/FrameworkBenchmarks` as a read-only GitHub repository (Issue `#10932`)[^tfb-sunset].
- **Final official round:** Round 23, released on February 24, 2025 (with accompanying infrastructure updates on 40 GbE hardware), stands as the final official round[^tfb-round23]. There is no Round 24, and upstream pull requests are closed/unaccepted[^tfb-sunset].
- **Local TFB execution remains possible:** The archived repository's `tfb` Docker harness and verification toolset remain intact as a static snapshot, allowing local Round 23 baseline comparisons if desired, but external visibility requires targeting active community benchmarks instead[^tfb-sunset][^tfb-wiki-add].

## 2. TechEmpower Submission & Test Contract (Local Harness / TFB-Compatible Reference)

Confidence: **High**.

Implementing a TFB-compatible suite remains useful as an internal or local Docker verification baseline (`tfb --mode verify --test <framework>`)[^tfb-wiki-add].

### Repository Layout & Configuration

Every submission under `frameworks/Python/<name>/` requires[^tfb-wiki-add]:

1. **`benchmark_config.json`**: Root manifest declaring `"framework"` and `"tests"` entries[^tfb-wiki-add]. Each test entry defines metadata used for grouping (`approach`: `Realistic` or `Stripped`; `classification`: `Full`, `Micro`, or `Platform`; `database`; `orm`: `Full`, `Micro`, or `Raw`; `flavor`; `webserver`; `versus`) plus route mappings (`json_url`, `plaintext_url`, `db_url`, `query_url`, `fortune_url`, `update_url`, `cached_query_url`) and internal container `port` (typically `8080`)[^tfb-wiki-add].
2. **`<test-name>.dockerfile`**: One Dockerfile per test permutation in `benchmark_config.json`, installing pinned dependencies and launching the server without manual intervention[^tfb-wiki-add].
3. **Verification gate**: Every entry must pass `tfb --mode verify --test <name>` before benchmarking[^tfb-wiki-add].

### Global HTTP Protocol & Header Rules

- **Mandatory `Date` header**: Must be present and accurate (recomputing once per second is explicitly allowed)[^tfb-wiki-tests]. Vertebra uses `hyper = "1"`[^src-cargo-toml], whose `http1::Builder` and `http2::Builder` enable `auto_date_header(true)` by default[^hyper-date].
- **Mandatory `Server` header**: Every response must carry a `Server` header identifying the implementation[^tfb-wiki-tests]. `vertebra-http` response encoding in `build_response_with_offloads` does not emit a `Server` header automatically[^src-encode-rs], so `ServerConfig` needs opt-in `VERTEBRA_SERVER_HEADER` injection.
- **Framing & Keep-Alive**: Must supply `Content-Length` or `Transfer-Encoding`, support HTTP keep-alive, and disable HTTP compression (`gzip`/`deflate` is prohibited)[^tfb-wiki-tests].
- **HTTP/1.1 Pipelining (`/plaintext`)**: Hyper's `serve_plain` configures `http1::Builder::new().keep_alive(true).pipeline_flush(false)`[^src-server-rs]. Exposing opt-in `VERTEBRA_H1_PIPELINE_FLUSH` enables pipelined plaintext evaluation without altering production defaults.

### TFB Test Types vs. Vertebra Readiness

Vertebra already defines internal scenarios (`SCENARIOS`[^src-scenarios], `ALL_TARGETS`[^src-targets]) and a native benchmark app (`create_native_data_app`[^src-data-native]) backed by `PostgresWorldDriver`[^src-db-postgres] (single pool checkout/lease per request and sorted `row_id` update locking). However, several gaps block strict TFB verification:

| TFB Test | Endpoint & Contract | Vertebra Current State | Gap / Action Required |
| --- | --- | --- | --- |
| **JSON Serialization** | `/json` — instantiate and serialize `{"message": "Hello, World!"}` dynamically per request (`application/json`)[^tfb-wiki-tests] | `data_native.py` returns pre-encoded `JSON_HELLO_PAYLOAD` bytes[^src-data-native] | **Must serialize dynamically per request** via `msgspec.json.encode(HelloMessage("Hello, World!"))` and inject `Server` header[^tfb-wiki-tests][^src-encode-rs] |
| **Plaintext** | `/plaintext` — `Hello, World!` (`text/plain`), HTTP/1.1 pipelined[^tfb-wiki-tests] | `vertebra_app.py` serves `PLAINTEXT_BODY`; data apps omit `/plaintext` | Add `/plaintext` to data apps, inject `Server` header[^src-encode-rs], and expose opt-in `h1_pipeline_flush`[^src-server-rs] |
| **Single DB Query** | `/db` — fetch 1 random `world` row (`id` 1..10000), serialize JSON object[^tfb-wiki-tests] | `data_native.py` + `PostgresWorldDriver` cover `/db`[^src-data-native][^src-db-postgres] | Inject `Server` header[^src-encode-rs]; keep `id` and `randomNumber` field names |
| **Multiple DB Queries** | `/queries?queries=N` — clamp `N` to `1..500` (default `1` if missing/non-int), return JSON array[^tfb-wiki-tests] | `data_native.py` clamps `queries` and runs `get_worlds`[^src-data-native] | Verify clamp range `1..500` and `Server` header[^tfb-wiki-tests][^src-encode-rs] |
| **Fortunes** | `/fortunes` — fetch all `Fortune` rows, append `"Additional fortune added at request time."`, sort by message, render HTML template with XSS escaping (`<`, `>`, `&`) and UTF-8[^tfb-wiki-tests] | **Not implemented** in `tools/benchmarks/` | Implement `fortune` seeding + `fetch_fortunes_*` on all `WorldDriver`s + `/fortunes` HTML rendering with `html.escape` |
| **Data Updates** | `/updates?queries=N` — clamp `1..500`, fetch `N` rows, assign new random numbers, persist `UPDATE`s, return JSON array[^tfb-wiki-tests] | `data_native.py` + `PostgresWorldDriver` sort `row_id`s to avoid deadlocks[^src-data-native][^src-db-postgres] | Inject `Server` header[^src-encode-rs]; confirm per-row `UPDATE` parity across `asyncpg` and `psycopg` |
| **Cached Queries** | `/cached-queries?count=N` — clamp `1..500`, read `CachedWorld` from local/localhost cache (`vertebra-redis` / `vertebra-valkey` or in-memory), serialize JSON[^tfb-wiki-tests] | `data_native.py` exposes `/cached-queries?count=` backed by process-local cache[^src-data-native] | Inject `Server` header[^src-encode-rs] and document cache mode |

## 3. Active External Benchmark Alternatives (2026)

Confidence: **High**.

Two active open-source benchmarks replace TechEmpower for external visibility and ongoing leaderboard tracking:

| Benchmark | Status & Scope | Required Directory & Metadata | Core Endpoints & Protocols | Verification Command |
| --- | --- | --- | --- | --- |
| **HttpArena** (`http-arena/HttpArena`)[^http-arena] | **Active primary target**. Covers HTTP/1.1, TLS, h2c, HTTP/2, HTTP/3 (QUIC), WebSockets, gRPC, and PostgreSQL sidecars (`$DB_THREADS=32` on dedicated 64-core host); tracks RPS, latency, CPU, and memory across component leagues (`frameworks`, `engines`, `infrastructure`) and maturity tiers (`flagship`, `emerging`, `experimental`)[^http-arena]. | `frameworks/<name>/` with `meta.json` (`type`, league, `"maintainers": ["<github-user>"]`), Dockerfile / `run.sh` using `--network host`[^http-arena]. | HTTP/1.1 (`8080`), HTTPS (`8081`), `h2c` (`8082`), H2/H3 TLS (`8443`); plaintext baseline, pipelined, dynamic JSON (`/data/dataset.json` loaded at startup, no pre-serialized caches), full-body upload consumption (no `Content-Length` shortcuts), PostgreSQL **`/async-db`** (`items` query) and **`/fortunes`** (200-row table + synthetic row + sort + XSS-escaped HTML), and unary gRPC[^http-arena]. | `./scripts/validate.sh <name>` (includes `Http11Probe` RFC 9110/9112 compliance) and `./scripts/benchmark.sh <name>`[^http-arena] |
| **The Benchmarker** (`the-benchmarker/web-frameworks`)[^benchmarker] | **Active secondary target**. Focuses on routing, JSON encode/decode, and multipart uploads across 30+ languages[^benchmarker]. | `python/<name>/` with `config.yaml` (omit `specs: v1` to select mandatory v2 contract)[^benchmarker]. | Mandatory **v2 contract** on **port `3000`** with 6 routes: `GET /` (empty), `GET /user/{id}` (returns JSON ID), `POST /user` (empty), JSON serialization, JSON deserialization (100-item payload), and multipart upload[^benchmarker]. | `bundle exec rake config` followed by `make -f python/<name>/.Makefile test` (Cucumber Gherkin route contract + RSpec)[^benchmarker] |

### HttpArena Leagues, Database Profiles & PostgreSQL Driver Matrix

HttpArena evaluates PostgreSQL end-to-end inside HTTP handlers (`db` family: `/async-db` and `/fortunes`) rather than through a standalone non-HTTP database benchmark[^http-arena]. Splitting submissions across HttpArena's component leagues and driver permutations answers distinct comparison questions:

1. **Flagship `frameworks` league (`vertebra`, `vertebra-ft`)**:
   - Pairs `Vertebra` + `vertebra-http` with native **`vertebra-postgres`** (`AsyncPostgreSQLDriver` + `ShmLeaseBroker` in multi-process SHM mode, or one shared Rust pool in free-threaded `3.14t`/`3.15t`)[^src-db-postgres][^src-targets].
   - Demonstrates SHM connection brokering eliminating per-worker pool fragmentation without an external PgBouncer sidecar, and showcases GIL-free `#[pymodule(gil_used = false)]` scaling on `3.14t`/`3.15t` where `asyncpg` and `psycopg[binary]` are gated to `<3.14`[^src-pyproject-toml].
2. **`engines` league (`vertebra-asgi`, `vertebra-rsgi`)**:
   - Uses `asyncpg` (matching `uvicorn`, `fastpysgi-asgi`, and `granian`) so `vertebra-server` competes apples-to-apples against other Python HTTP/ASGI/RSGI engines without conflating server overhead and database-driver differences[^http-arena][^src-targets].
3. **ORM / Driver ablation (`vertebra-asyncpg`, `vertebra-psycopg`, `vertebra-sqlspec`, `vertebra-alchemy`)**:
   - Isolates pure driver cost (`vertebra-postgres` vs `asyncpg` vs `psycopg` sync/async) and ORM overhead (`SQLSpec` vs `Advanced Alchemy` `+vtb_async`) while holding `Vertebra` + `vertebra-http` constant[^src-db-postgres][^src-db-orm].

## 4. Recommended Test Variations to Submit (and What to Skip)

Confidence: **High**.

### Tier 1 — Submit First (Flagship)

1. **`vertebra` (Native Framework + `vertebra-http` + `vertebra-postgres`)**:
   - Embedded (`SO_REUSEPORT`) for stateless CPU endpoints and **SHM worker pool with `ShmLeaseBroker`** for multi-worker PostgreSQL.
   - Targets: **HttpArena** (`frameworks` league), **The Benchmarker** (v2 port `3000`), and local archived **TFB** (`orm: Raw`).
2. **`vertebra-ft` (Free-Threaded Python `3.14t`/`3.15t` Embedded Multi-Thread)**:
   - Native `Vertebra` + `vertebra-postgres` (`VERTEBRA_WORKERS=0`, `VERTEBRA_THREADS=N`).
   - Targets: **HttpArena** and local archived **TFB**.

### Tier 2 — Engine & PostgreSQL Driver/ORM Variants

3. **`vertebra-asgi` and `vertebra-rsgi` (HttpArena `engines` league)**:
   - `vertebra-server` hosting standard ASGI/RSGI apps with `asyncpg`, competing directly against `uvicorn`, `fastpysgi-asgi`, and `granian`.
4. **`vertebra-asyncpg` and `vertebra-psycopg` (GIL `<3.14`)**:
   - Native `Vertebra` + `vertebra-http` paired with `asyncpg` and `psycopg` (sync `ConnectionPool` + async `AsyncConnectionPool`) in the internal 2D ablation matrix, local TFB, and optional HttpArena driver permutations.
5. **`vertebra-sqlspec` and `vertebra-alchemy` (`postgresql+vtb_async`)**:
   - Native `Vertebra` + `SQLSpec` (`orm: Micro`) and `Advanced Alchemy` (`orm: Full`) in the internal matrix, local TFB, and HttpArena (subject to maintainer acceptance of multi-ORM directories).

### What to Skip

- **Upstream PRs to `TechEmpower/FrameworkBenchmarks`**: The repository is archived read-only; no PRs can merge[^tfb-sunset].
- **Additional Database Backends (MySQL, MariaDB, MongoDB, Oracle, MSSQL) in initial external submissions**: HttpArena centers DB benchmarks on PostgreSQL sidecars[^http-arena], and maintaining extra DB Dockerfiles fragments effort without improving leaderboard visibility.
- **`Stripped` / Pre-Encoded "Platform" Shortcuts**: Pre-serializing JSON payloads or bypassing request body reads violates both TFB and HttpArena anti-cheat rules[^tfb-wiki-tests][^http-arena] and obscures real application performance.

## 5. Confidence & Limitations

- **Dual-mode container installs (`pypi` vs `source`)**: PyPI indexes `vertebra-core` with optional extras such as `vertebra-core[postgres]`[^src-pyproject-toml], whereas standalone companion wheel resolution on PyPI for an unreleased version must fall back cleanly. Every external Dockerfile should support `ARG INSTALL_SOURCE=pypi|source` so local verification works immediately from source while upstream PRs install cleanly from PyPI once tagged.
- **Volatile active benchmark specs**: Both `http-arena/HttpArena` and `the-benchmarker/web-frameworks` update profile names and validation scripts continuously; exact profile flags and `meta.json` schemas must be validated against upstream `HEAD` via `./scripts/validate.sh` / `rake config` at submission time[^http-arena][^benchmarker].

[^tfb-sunset]: `https://github.com/TechEmpower/FrameworkBenchmarks/issues/10932` — TechEmpower FrameworkBenchmarks sunset and archive announcement (March 24, 2026).
[^tfb-round23]: `https://www.techempower.com/benchmarks/` — TechEmpower Round 23 final official release (February 24, 2025).
[^tfb-wiki-tests]: `https://github.com/TechEmpower/FrameworkBenchmarks/wiki/Project-Information-Framework-Tests-Overview` — Official TFB test types, headers, and verification rules.
[^tfb-wiki-add]: `https://github.com/TechEmpower/FrameworkBenchmarks/wiki/Development-How-To-Add-Frameworks-or-Tests` — Official TFB submission layout, `benchmark_config.json`, Dockerfile, and `tfb --mode verify` rules.
[^http-arena]: `https://github.com/http-arena/HttpArena` — HttpArena repository, profiles (HTTP/1.1, TLS, h2c, HTTP/2, HTTP/3, WS, gRPC, PostgreSQL), `meta.json`, and `validate.sh`/`benchmark.sh` rules.
[^benchmarker]: `https://github.com/the-benchmarker/web-frameworks` — The Benchmarker repository, mandatory v2 contract (port 3000, 6 routes), `config.yaml`, and Cucumber verification.
[^hyper-date]: `https://docs.rs/hyper/latest/hyper/server/conn/http1/struct.Builder.html#method.auto_date_header` — Hyper 1.x `auto_date_header` default (`true`).
[^src-server-rs]: `src/rs/vertebra-http/src/server.rs::serve_plain` — Hyper 1.x `http1::Builder` configuration (`keep_alive(true)`, `pipeline_flush(false)`).
[^src-encode-rs]: `src/rs/vertebra-http/src/response/encode.rs::build_response_with_offloads` — Response header assembly (no automatic `Server` header).
[^src-cargo-toml]: `src/rs/Cargo.toml` — Workspace `hyper = "1"` dependency and 21 Rust crates.
[^src-pyproject-toml]: `pyproject.toml` — `vertebra-core` packaging, `postgres-bench` `<3.14` gate, and optional extras.
[^src-data-native]: `tools/benchmarks/apps/data_native.py::create_native_data_app` — Existing native TechEmpower-style benchmark endpoints.
[^src-db-postgres]: `tools/benchmarks/apps/db/postgres.py::PostgresWorldDriver` — Native PostgreSQL `WorldDriver` and `PsycopgWorldDriver` (`psycopg` sync + `asyncpg` lazy async).
[^src-db-orm]: `tools/benchmarks/apps/_db_orm_drivers.py::SQLSpecWorldDriver` — SQLSpec and Advanced Alchemy PostgreSQL `WorldDriver`s.
[^src-scenarios]: `tools/benchmarks/scenarios.py::SCENARIOS` — Internal benchmark scenario catalog.
[^src-targets]: `tools/benchmarks/targets.py::ALL_TARGETS` — Internal server target matrix (embedded, SHM, free-threaded, ASGI/RSGI/WSGI, gRPC).
