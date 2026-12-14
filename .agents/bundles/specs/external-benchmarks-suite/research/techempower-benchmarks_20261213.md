---
type: Research
research_id: "techempower-benchmarks-20261213"
title: "Primary-Source Audit: External HTTP/Database Benchmark Contracts and PostgreSQL Ablation"
description: "Verified primary-source contracts for HttpArena (meta.json, profiles, endpoints, benchmark.proto, 9-column items, 200-row fortune), The Benchmarker v2 (config.yaml, Mustache Dockerfile, 6 Gherkin routes on port 3000), archived TechEmpower FrameworkBenchmarks, and Vertebra's internal PostgreSQL SHM ablation design."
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
  - postgres
  - sqlspec
generated:
  by: black-belt/0.3
  at: "2026-12-13T22:25:00Z"
verified:
  - by: agent:researcher
    at: "2026-12-13T22:25:00Z"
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
    title: "HttpArena repository, scripts/lib/profiles.sh, scripts/validate.sh, requests/benchmark.proto, and data/pgdb-seed.sql"
  - id: benchmarker
    resource: https://github.com/the-benchmarker/web-frameworks
    title: "The Benchmarker repository, SCENARIO.md, python/Dockerfile, and .spec/v2 Gherkin feature tests"
  - id: hyper-date
    resource: https://docs.rs/hyper/latest/hyper/server/conn/http1/struct.Builder.html#method.auto_date_header
    title: "Hyper 1.x auto_date_header default (true)"
  - id: src-server-rs
    resource: repo:src/rs/vertebra-http/src/server.rs::serve_plain
    title: "Hyper 1.x http1::Builder configuration (keep_alive(true), pipeline_flush(false))"
  - id: src-response-rs
    resource: repo:src/rs/vertebra-http/src/response/mod.rs::dispatch_request
    title: "Shared HTTP/1.1, HTTP/2, and HTTP/3 request dispatch path"
  - id: src-cargo-toml
    resource: repo:src/rs/Cargo.toml
    title: "Workspace hyper = \"1\" dependency and Rust crates"
  - id: src-pyproject-toml
    resource: repo:pyproject.toml
    title: "vertebra-core packaging, postgres-bench <3.14 constraint, and optional extras"
  - id: src-data-native
    resource: repo:tools/benchmarks/apps/data_native.py::create_native_data_app
    title: "Existing native benchmark endpoints"
  - id: src-db-postgres
    resource: repo:tools/benchmarks/apps/db/postgres.py::PostgresWorldDriver
    title: "Native PostgreSQL WorldDriver and PsycopgWorldDriver"
  - id: src-db-orm
    resource: repo:tools/benchmarks/apps/_db_orm_drivers.py::SQLSpecWorldDriver
    title: "SQLSpec and Advanced Alchemy PostgreSQL WorldDrivers"
  - id: src-sqlspec-proxy
    resource: repo:src/py/vertebra/extensions/sqlspec/plugin.py::ProxyAsyncConfig
    title: "SQLSpec SHM broker proxy config wrapping upstream async drivers"
  - id: src-grpc
    resource: repo:src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry
    title: "Native protobuf gRPC service registry"
  - id: src-scenarios
    resource: repo:tools/benchmarks/scenarios.py::SCENARIOS
    title: "Internal benchmark scenario catalog"
  - id: src-targets
    resource: repo:tools/benchmarks/targets.py::ALL_TARGETS
    title: "Internal server target matrix and ports"
---

# Primary-Source Audit: External HTTP/Database Benchmark Contracts and PostgreSQL Ablation

<!-- truth: start -->
- TechEmpower `FrameworkBenchmarks` was archived read-only on March 24, 2026 (`#10932`) after Round 23 (February 24, 2025); local `tfb` Docker execution remains useful as a reference suite, while external submissions target **HttpArena** (`http-arena/HttpArena`) and **The Benchmarker** (`the-benchmarker/web-frameworks`).
- HttpArena validates `frameworks/<name>/meta.json` (`display_name`, `language`, `engine`, `type`, optional `mode`/`completeness`, `description`, `repo`, `enabled`, `tests`, `spec`, `maintainers`) against `scripts/lib/profiles.sh` across `--network host` ports `8080`/`8081`/`8082`/`8443`. Standard-mode `/fortunes` requires a real template file on disk (200 seeded rows), `/async-db` queries a 9-column `items` table, TLS `POST /echo` (`8gbit`) replaces `/upload`, `POST /json?k=K` rotates arrays, and gRPC implements `benchmark.BenchmarkService/GetSum`.
- The Benchmarker v2 generates Dockerfiles from `python/Dockerfile` (`pip install .`) merged with `python/<name>/config.yaml` (`specs: v2`). Its `.spec/v2/*.feature` tests on port `3000` enforce `415` before body parse, percent-decoded query duplicate rejection, ASCII-only 8-digit user IDs, 100-item checksum validation, and SHA-256 multipart upload.
- Vertebra's SQLSpec SHM proxy (`ProxyAsyncConfig` over `AsyncpgConfig` or `PsycopgAsyncConfig` + `AsyncBrokerTransport`) coordinates cross-worker SHM connection leases and Arrow spill for third-party drivers while running `SQLSpecAsyncProvider` in-process per worker; it belongs in the internal `pg-ablation` matrix alongside native `vertebra-postgres`, keeping external HttpArena submissions lean and focused.
- Recommended external scope stays lean: 3 HttpArena entries (`vertebra`, `vertebra-asgi`, `vertebra-grpc`), 1 Benchmarker v2 entry (`python/vertebra/`), and 3 local TFB Dockerfiles (`vertebra.dockerfile`, `vertebra-ft.dockerfile`, `vertebra-sqlspec.dockerfile`).
<!-- truth: end -->

## 1. TechEmpower Framework Benchmarks Status & Local Reference Contract

Confidence: **High**.

TechEmpower `FrameworkBenchmarks` was sunset and archived read-only on March 24, 2026 (`#10932`)[^tfb-sunset]. Round 23 (February 24, 2025) stands as the final official round, and upstream pull requests are no longer accepted[^tfb-round23]. The archived `tfb` Docker harness remains runnable locally for Round 23 reference comparisons[^tfb-wiki-add].

### Local TFB Layout & Protocol Rules

Every local reference suite under `frameworks/Python/<name>/` requires[^tfb-wiki-add]:

1. `benchmark_config.json`: declares `"framework"` and `"tests"`, where `"default"` maps to `<framework>.dockerfile` and every named test `<k>` maps 1:1 to `<k>.dockerfile`, specifying `port` (`8080`), `approach` (`Realistic`), `classification` (`Micro`), `database` (`Postgres`), `orm` (`Raw`, `Micro`, or `Full`), and the 7 route URLs (`/json`, `/plaintext`, `/db`, `/queries?queries=`, `/fortunes`, `/updates?queries=`, `/cached-queries?count=`).
2. Global HTTP rules[^tfb-wiki-tests]:
   - Mandatory `Date` header (provided automatically by `hyper = "1"` `auto_date_header(true)`)[^src-cargo-toml][^hyper-date].
   - Mandatory `Server` header (opt-in via `VERTEBRA_SERVER_HEADER` injected once in `dispatch_request` across HTTP/1.1, HTTP/2, and HTTP/3)[^src-response-rs].
   - HTTP/1.1 pipelining support on `/plaintext` (opt-in via `VERTEBRA_H1_PIPELINE_FLUSH` on `serve_plain`)[^src-server-rs].
   - No HTTP compression, dynamic per-request JSON serialization on `/json`, and XSS-escaped UTF-8 HTML on `/fortunes`.

### Vertebra Gaps Against Internal & TFB Compliance

Existing `tools/benchmarks/apps/data_native.py`[^src-data-native], `data_asgi.py`, `data_rsgi.py`, `data_wsgi.py`, and `data_frameworks.py` cover `/db`, `/queries`, `/updates`, and `/cached-queries`, but:

- `/json` returns pre-encoded `JSON_HELLO_PAYLOAD` bytes instead of encoding a fresh object per request.
- `/plaintext`, `/fortunes`, and `/async-db` are missing on the data benchmark apps.
- `PsycopgWorldDriver` conflates `psycopg` sync with `asyncpg` async instead of exposing isolated `AsyncpgWorldDriver` and `PsycopgAsyncWorldDriver` classes[^src-db-postgres].

## 2. HttpArena Primary-Source Contract (`http-arena/HttpArena`)

Confidence: **High**.

HttpArena is the primary active external benchmark covering HTTP/1.1, TLS, h2c, HTTP/2, HTTP/3 (QUIC), WebSockets, unary gRPC, and PostgreSQL sidecars (`postgres:18` on `localhost:5432`)[^http-arena].

### Exact `meta.json` Schema & Entry Types

Every entry under `frameworks/<name>/meta.json` uses these fields (no `league`, `name`, or `profiles` keys)[^http-arena]:

- `display_name`: display label (`"Vertebra"`, `"Vertebra ASGI"`, `"Vertebra gRPC"`).
- `language`: `"Python"`.
- `engine`: underlying HTTP engine (`"vertebra-http"`).
- `type`: `"emerging"` for newly submitted frameworks (ranked in the same leaderboard pool as `"flagship"`) or `"engine"` for raw server entries (`vertebra-asgi`).
- `mode`: `"standard"` for framework entries (`vertebra`, `vertebra-grpc`); omit `mode` on `"engine"` entries (`vertebra-asgi`).
- `completeness`: `{"routing": true, "middleware": true, "request": true, "response": true}` on full HTTP framework entries (`vertebra`); omit on `"engine"` entries and on gRPC-only entries (`vertebra-grpc`).
- `description`, `repo`, `enabled: true`, `tests` (exact keys from `scripts/lib/profiles.sh`), `spec` (`["h1", "h2", "h3", "ws"]` or subset validated by `scripts/lib/spec.sh`), and `maintainers: ["cofin"]`.

### Ports, Mounts & Profile Endpoint Contracts

Containers run with `--network host` and optional read-only mounts `/data/dataset.json` (50 items), `/data/static/` (20 assets, 15 with `.gz`/`.br` sidecars), and `/certs/server.{crt,key}` plus `DATABASE_URL` and `DATABASE_MAX_CONN` (default `256`)[^http-arena]:

| Port | Protocol | Profiles | Contract |
| --- | --- | --- | --- |
| `8080` | HTTP/1.1 + WS (or h2c for `vertebra-grpc`) | `baseline`, `limited-conn`, `async`, `latency-1m`, `latency-10k`, `json`, `json-comp`, `async-db`, `fortunes`, `echo-ws`, `echo-ws-pipeline`, `echo-ws-limited`, `unary-grpc` | `GET`/`POST /baseline11?a=&b=` sums query params (+ integer POST body), `GET /pipeline` returns `"ok"`, `GET /delay/{ms}` awaits `ms / 1000` and returns `str(ms)`, `GET /json/{count}?m=N` slices `/data/dataset.json` computing `total = price * quantity * m` and returns `{"items": [...], "count": N}` (with gzip/br on `json-comp`), `POST /json?k=K` parses arbitrary RFC 8259 JSON (up to 1 MiB, returning `4xx` on invalid JSONTestSuite `n_*` inputs and preserving int/float/bool types) and recursively reverses + rotates right every array by `k % len(arr)`, `GET /ws` echoes frames, `GET /async-db?min=&max=&limit=` queries 9-column `items` returning `{"items": [...], "count": N}`, `GET /fortunes` queries 200-row `fortune`, appends runtime row, sorts ordinally by `message`, and renders via a real template file on disk (`templates/fortunes.html` with Jinja2 `autoescape=True`). |
| `8081` | HTTPS HTTP/1.1 TLS | `json-tls`, `static-tls`, `8gbit` | Same `/json/{count}?m=N`, `GET /static/*` served live from `/data/static` (`precompressed=True`; Vertebra's `IndexedWhenManifest` serves live from disk without a Vite manifest, passing the 2-second file-replacement staleness check), and `POST /echo` reading full `Content-Length` or chunked body (including 0-byte body) and returning exact bytes as `application/octet-stream`. |
| `8082` | Cleartext HTTP/2 (`h2c`) | `baseline-h2c`, `json-h2c` | `GET /baseline2?a=&b=` returns `str(a + b)` as `text/plain`; `GET /json/{count}?m=N` with `VERTEBRA_H2C=1`. |
| `8443` | HTTPS HTTP/2 + HTTP/3 QUIC | `baseline-h2`, `static-h2`, `baseline-h3`, `static-h3`, `unary-grpc-tls` | `GET /baseline2?a=&b=`, `GET /static/*`, and TLS `POST /benchmark.BenchmarkService/GetSum` with `VERTEBRA_HTTP3=1`. |

### PostgreSQL Schemas (`data/pgdb-seed.sql`) & gRPC Proto (`requests/benchmark.proto`)

- `items` table: 9 columns (`id`, `name`, `category`, `price`, `quantity`, `active`, `tags` JSONB array of strings, `rating_score`, `rating_count`). `GET /async-db?min=10&max=50&limit=50` filters `WHERE price BETWEEN $1 AND $2 LIMIT $3` (`limit` clamped `[1, 50]`), shaping each item with `tags` decoded to `list[str]`, `active` as `bool`, and nested `rating: {"score": ..., "count": ...}`, wrapped in `{"items": [...], "count": len(items)}`. Out-of-range queries return `{"items": [], "count": 0}`[^http-arena].
- `fortune` table: 200 seeded rows (12 canonical TFB rows + 188 synthetic adages containing `&`, `'`, `"`, and em-dash). Standard mode forbids inline Python string concatenation and requires a template file on disk (`templates/fortunes.html`) rendering `201` rows in `18432..65536` bytes with `<script>` escaped to `&lt;script&gt;`[^http-arena].
- `benchmark.proto`: `service BenchmarkService { rpc GetSum (SumRequest) returns (SumReply); }` where `SumRequest { int32 a = 1; int32 b = 2; }` and `SumReply { int32 result = 1; }`, served at `/benchmark.BenchmarkService/GetSum` via `GrpcServiceRegistry`[^src-grpc][^http-arena]. Splitting `vertebra-grpc` into its own entry avoids turning on `VERTEBRA_H2C=1` `MSG_PEEK` on `:8080` for `vertebra`'s HTTP/1.1 profiles.

## 3. The Benchmarker v2 Primary-Source Contract (`the-benchmarker/web-frameworks`)

Confidence: **High**.

The Benchmarker generates each framework's `Dockerfile` from `python/Dockerfile` (a Mustache template running `pip install .`) merged with `python/config.yaml` and `python/<name>/config.yaml` via `bundle exec rake config`[^benchmarker].

### Required Files & Exact 6-Route Gherkin Contract (Port `3000`)

`python/vertebra/` ships `config.yaml` (explicit `specs: v2`, `reviewers: [cofin]`, `framework: {website, github: cofin/vertebra, version, engines: [vertebra]}`, `language.engines.vertebra.command` launching `vtb run server:app --host 0.0.0.0 --port 3000 --workers $(nproc) --no-banner` with `VERTEBRA_ACCESS_LOG=0`), `pyproject.toml` (PEP 621 manifest depending on `vertebra-core`), and `server.py` implementing all 6 `.spec/v2/*.feature` routes[^benchmarker]:

1. `GET /` -> `200`, empty body `b""`.
2. `GET /user/{id}` -> percent-decode `{id}`, require exact 8 ASCII digits (`len == 8`, `isascii()`, `isdigit()`), return `200` `{"id": val}`; reject non-ASCII digits, newlines, wrong lengths, or missing values with `400`/`404` and ignore query `?id=`.
3. `POST /user` -> `200`, empty body `b""`.
4. `GET /serialization?seed=abcdefgh` -> inspect the raw query string before dict collapsing and reject empty or trailing `&` segments. Percent-decode parameter keys and require exact 1 param with decoded key `"seed"` and exact 8 lowercase ASCII letters (`len == 8`, `isascii()`, `islower()`, `isalpha()`). Return `200` with 100 `{"seed": seed}` objects via `encode_json_bytes`, or `400` on invalid inputs.
5. `POST /deserialization` -> validate `Content-Type` before body parsing (`application/json`, `*/*+json`, `text/x-json`, `application/jsonrequest`, case-insensitive without `; params`; return `415` otherwise even on empty/malformed body). Reject any query string with `400`. Decode a JSON object with `items` of exact length `100` where each item is a `dict` with `"id"` as `int` (not `bool`) or finite integral `float` in `[0, 1_000_000]`, returning `200` `{"count": 100, "checksum": sum_ids}`.
6. `POST /upload` -> validate `Content-Type` before body parsing: require `multipart/form-data` (else `415`) with a non-empty valid `boundary` (else `400`), supporting 256 KiB+ payloads. Require exact 1 uploaded file part named `"file"` with non-empty `filename`, ignoring unselected `filename=""` parts, extra fields, and query `?file=`, and rejecting text-field or duplicate `"file"` parts with `400`. Return `200` `{"first_byte": null, "last_byte": null, "checksum": sha256(b"").hexdigest()}` for 0-byte files or `{"first_byte": data[0], "last_byte": data[-1], "checksum": sha256(data).hexdigest()}` otherwise.

## 4. SQLSpec SHM Proxy Evaluation & Lean Permutation Selection

Confidence: **High**.

### Why SQLSpec `ProxyAsyncConfig` Belongs in Internal `pg-ablation`, Not External HttpArena

Vertebra's `ProxyAsyncConfig`[^src-sqlspec-proxy] wraps upstream `sqlspec.adapters.asyncpg.AsyncpgConfig` or `sqlspec.adapters.psycopg.PsycopgAsyncConfig` with `AsyncBrokerTransport` (`ShmLeaseTable` via `VERTEBRA_BROKER_SHM_FD` / `VERTEBRA_BROKER_SHM`):

- **What it measures well**: Cross-process SHM connection lease coordination under a shared 40-connection budget (avoiding static `40 / 4 = 10` per-worker pool fragmentation) plus `VTBARROW` Arrow SHM spill (`>= 256` rows or `>= 64 KiB`) and `ProxyAsyncDriver._Projection`.
- **Current architectural trade-off**: `SQLSpecAsyncProvider` executes in-process per worker and adds `BrokerRPCRequest`/`BrokerRPCResponse` framing per query rather than multiplexing onto a single external host pool daemon. Because of that per-query RPC overhead, benchmarking `ProxyAsyncConfig` over `asyncpg` and `psycopg` is high-signal inside Vertebra's internal `pg-ablation` matrix (quantifying SHM lease vs raw per-worker vs native `vertebra-postgres` overhead), while external HttpArena entries should run native `vertebra-postgres` (on `vertebra`) and raw `asyncpg` (on `vertebra-asgi`).
- **DSN parameter invariant**: `tools/benchmarks/targets.py` appends `?shm_broker=true` to `VTB_BENCH_DB_DSN` for native Rust broker targets, which `asyncpg` and `psycopg` reject as an unknown URI parameter. Upstream `asyncpg`, `psycopg`, and `ProxyAsyncConfig` drivers must strip `shm_broker` from the DSN while still receiving `VTB_BENCH_BROKER_MODE=shm_broker` and `BrokerHostHook` SHM environment variables.

### Selected Lean Permutations

1. **Internal `pg-ablation` additions (`tools/benchmarks/targets.py`, ports `8171`–`8175`)**[^src-targets][^src-scenarios]:
   - 5 new 4-worker `Topology.SHM` targets under a 40-connection total budget: `vtb-data-shm-asyncpg-4w` (`8171`), `vtb-data-shm-psycopg-4w` (`8172`), `vtb-data-sqlspec-asyncpg-4w` (`8173`), `vtb-data-sqlspec-asyncpg-shm-broker-4w` (`8174`), `vtb-data-sqlspec-psycopg-shm-broker-4w` (`8175`).
   - Combined in the `pg-ablation` CLI preset with existing SHM native/ORM targets (`8110`–`8111`, `8160`–`8163`) and `granian-asgi-data-{stdlib,sqlspec,aa}` (`8164`–`8166`), avoiding redundant embedded/ASGI/RSGI target proliferation.
2. **HttpArena (`tools/benchmarks/external/http_arena/frameworks/`)**:
   - 3 entries: `vertebra` (`emerging`, `standard`, native `vertebra-postgres` + SHM `LeaseBroker`), `vertebra-asgi` (`engine`, raw ASGI + `asyncpg`), and `vertebra-grpc` (`emerging`, `standard`, `GrpcServiceRegistry` protobuf).
3. **The Benchmarker v2 (`tools/benchmarks/external/the_benchmarker/python/vertebra/`)**:
   - 1 entry: `config.yaml`, `pyproject.toml`, `server.py`, `README.md`.
4. **Local Archived TFB (`tools/benchmarks/external/techempower/frameworks/Python/vertebra/`)**:
   - 3 Dockerfiles: `vertebra.dockerfile` (`default`, native `vertebra-postgres` + SHM `LeaseBroker`), `vertebra-ft.dockerfile` (`3.14t`/`3.15t` free-threaded + `vertebra-postgres`), and `vertebra-sqlspec.dockerfile` (`SQLSpec` + `vertebra-postgres`).

### What to Skip

- Upstream PRs to archived `TechEmpower/FrameworkBenchmarks`[^tfb-sunset].
- Duplicate HttpArena entries (`vertebra-ft`, `vertebra-rsgi`, `vertebra-sqlspec`, `vertebra-alchemy`) and duplicate TFB Dockerfiles (`vertebra-asyncpg`, `vertebra-psycopg`, `vertebra-alchemy`) that add maintenance overhead without adding leaderboard signal.
- Non-PostgreSQL external DB Dockerfiles and pre-encoded JSON / skipped-body shortcuts[^tfb-wiki-tests][^http-arena].

## 5. Confidence & Limitations

- **Dual-mode container builds (`pypi` vs `source`)**: `vertebra-core` and companion wheels follow `pyproject.toml` extras (`<3.14` constraint on `asyncpg` and `psycopg[binary,pool]`)[^src-pyproject-toml]. External Dockerfiles default `ARG INSTALL_SOURCE=pypi` so upstream CI builds directly from each entry directory, while `INSTALL_SOURCE=source` supports local builds from repository source before tagging.
- **Upstream schema drift**: HttpArena and The Benchmarker evolve profile lists and Gherkin assertions continuously; re-run `./scripts/validate.sh <name>` and `bundle exec rake config && make -f python/vertebra/.Makefile test` against upstream `HEAD` before opening external PRs[^http-arena][^benchmarker].
