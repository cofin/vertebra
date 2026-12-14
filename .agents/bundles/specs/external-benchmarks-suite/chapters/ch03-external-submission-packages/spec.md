---
type: Spec
kind: Spec
parent_prd: null
parent_flow: external-benchmarks-suite
chapter_id: ch03-external-submission-packages
title: "Chapter 03: Lean HttpArena, The Benchmarker v2 & Local Archived TFB Packages"
description: "Author lean PR-ready external benchmark packages under tools/benchmarks/external/ for HttpArena (3 entries: vertebra, vertebra-asgi, vertebra-grpc), The Benchmarker v2 (python/vertebra/ on port 3000), and local archived TFB (3 Dockerfiles), backed by offline manifest and route contract tests."
status: stable
state: planned
planning_status: complete
depends_on_chapters:
  - ch01-http-ingress-and-pg-drivers
  - ch02-benchmark-endpoints-and-matrix
replan_trigger: null
current_task: "ch03:t01"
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
  - http-arena
  - techempower
  - benchmarks
  - docker
  - postgres
  - grpc
sources:
  - id: root-spec
    resource: repo:.agents/bundles/specs/external-benchmarks-suite/spec.md
    title: "Root specification for external-benchmarks-suite"
  - id: research-tfb
    resource: repo:.agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md
    title: "Primary-Source Audit: External HTTP/Database Benchmark Contracts and PostgreSQL Ablation"
  - id: data-backend
    resource: repo:tools/benchmarks/apps/_data_backend.py::DataBackend
    title: "Shared benchmark backend and query helpers"
  - id: db-postgres
    resource: repo:tools/benchmarks/apps/db/postgres.py::PostgresWorldDriver
    title: "Native PostgreSQL, asyncpg, and psycopg WorldDrivers"
  - id: app-native
    resource: repo:tools/benchmarks/apps/data_native.py::create_native_data_app
    title: "Vertebra native benchmark application"
  - id: grpc-registry
    resource: repo:src/py/vertebra/extensions/grpc/registry.py::GrpcServiceRegistry
    title: "Vertebra native protobuf gRPC registry"
---

# Chapter 03: Lean HttpArena, The Benchmarker v2 & Local Archived TFB Packages

<!-- truth: start -->
- `tools/benchmarks/external/http_arena/frameworks/` ships 3 self-contained PR-ready entries (`vertebra`, `vertebra-asgi`, `vertebra-grpc`) matching HttpArena's exact `meta.json` schema (`display_name`, `language`, `engine`, `type`, `tests`, `maintainers`, optional `mode`/`completeness`/`spec`), multi-port `launcher.py`, and `ARG INSTALL_SOURCE=pypi|source` `Dockerfile`s.
- `vertebra` implements Standard-mode `/fortunes` via Jinja2 `templates/fortunes.html` (`autoescape=True`), 9-column `/async-db?min=&max=&limit=` returning `{"items": [...], "count": N}`, `/json/{count}?m=`, `POST /json?k=` strict RFC 8259 recursive array reverse+rotate, TLS `POST /echo` (`8gbit`), built-in Rust static mount `/static` -> `/data/static`, `/ws` echo, `/baseline11`, `/baseline2`, `/pipeline`, and `/delay/{ms}`.
- `vertebra-grpc` serves `/benchmark.BenchmarkService/GetSum` (`SumRequest{a,b} -> SumReply{result}`) via `GrpcServiceRegistry` on `:8080` (`VERTEBRA_H2C=1`) and `:8443` (TLS), avoiding `MSG_PEEK` overhead on `vertebra`'s HTTP/1.1 profiles.
- `tools/benchmarks/external/the_benchmarker/python/vertebra/` ships upstream Mustache-compatible `config.yaml` (`specs: v2`), `pyproject.toml`, `server.py` (all 6 `.spec/v2/*.feature` routes on port `3000`), and `README.md`.
- `tools/benchmarks/external/techempower/frameworks/Python/vertebra/` ships `benchmark_config.json`, self-contained `app.py`, `README.md`, and 3 Dockerfiles (`vertebra.dockerfile`, `vertebra-ft.dockerfile`, `vertebra-sqlspec.dockerfile`) with `VERTEBRA_SERVER_HEADER=vertebra` and `VERTEBRA_H1_PIPELINE_FLUSH=1`.
- `test_external_benchmark_submissions.py` verifies all manifests, Dockerfiles, zero `tools.*` imports, and route edge cases completely offline.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Chapter 03 delivers `R6`, `R7`, `R8`, and the submission contract portion of `R9` from the root spec[^root-spec] against the verified upstream contracts in the primary-source audit[^research-tfb].

## 2. Requirements, Concrete Contracts & Architecture

### Concrete Contracts

- **HttpArena Package (`tools/benchmarks/external/http_arena/`)**[^research-tfb]:
  - Three self-contained entry directories under `frameworks/` (`vertebra`, `vertebra-asgi`, `vertebra-grpc`), each copyable 1:1 into `http-arena/HttpArena/frameworks/<name>/` with zero `tools.*` or `../../` runtime imports and `ARG INSTALL_SOURCE=pypi|source` `Dockerfile`s (default `pypi`).
  - `frameworks/vertebra/`:
    - `meta.json`: `display_name: "Vertebra"`, `language: "Python"`, `engine: "vertebra-http"`, `type: "emerging"`, `mode: "standard"`, `completeness: {"routing": true, "middleware": true, "request": true, "response": true}`, `description`, `repo: "https://github.com/cofin/vertebra"`, `enabled: true`, `spec: ["h1", "h2", "h3", "ws"]`, `maintainers: ["cofin"]`, and exact `tests` keys from `scripts/lib/profiles.sh` (`baseline`, `limited-conn`, `async`, `latency-1m`, `latency-10k`, `json`, `json-comp`, `json-tls`, `8gbit`, `static-tls`, `async-db`, `fortunes`, `baseline-h2`, `static-h2`, `baseline-h2c`, `json-h2c`, `baseline-h3`, `static-h3`, `echo-ws`, `echo-ws-pipeline`, `echo-ws-limited`).
    - `app.py` + `templates/fortunes.html`: follows the conventions in `DataBackend`[^data-backend], `PostgresWorldDriver`[^db-postgres], and `create_native_data_app`[^app-native]. Implements `GET`/`POST /baseline11`, `GET /baseline2`, `GET /pipeline`, `GET /delay/{ms}`, `GET /json/{count}?m=`, and `POST /json?k=` (strict RFC 8259 decode up to 1 MiB, reversing and right-rotating every array by `k % len(arr)`). Also serves `POST /echo` (full body read as `application/octet-stream`), `/static/*` via Rust static mount (`/data/static`, `precompressed=True`), `/ws` echo, `/async-db?min=&max=&limit=` (9-column `items` returning `{"items": [...], "count": N}`), and `/fortunes` via Jinja2 `templates/fortunes.html` (`autoescape=True`). Uses `vertebra-postgres` + SHM `LeaseBroker` when `DATABASE_URL` is configured.
    - `launcher.py`: spawns `vtb run` processes for `:8080`, `:8082` (`VERTEBRA_H2C=1`), and when `/certs/server.crt` + `/certs/server.key` exist, `:8081` (TLS HTTP/1.1) and `:8443` (TLS HTTP/2 + `VERTEBRA_HTTP3=1`), forwarding `SIGTERM`/`SIGINT`.
  - `frameworks/vertebra-asgi/`:
    - `meta.json`: `display_name: "Vertebra ASGI"`, `language: "Python"`, `engine: "vertebra-http"`, `type: "engine"` (omits `mode` and `completeness`), `spec: ["h1"]`, `maintainers: ["cofin"]`, `tests: ["baseline", "limited-conn", "async", "latency-1m", "latency-10k", "json", "json-comp", "json-tls", "8gbit", "static-tls", "async-db", "fortunes"]`.
    - `app.py` + `launcher.py`: raw ASGI 3.0 application loading `asyncpg` via `vertebra.utils.module_loader.import_optional` (so default dev-venv `pyright` passes without `asyncpg` installed) on `:8080` and `:8081` (TLS when certs exist) launched with `vtb run --asgi`.
  - `frameworks/vertebra-grpc/`:
    - `meta.json`: `display_name: "Vertebra gRPC"`, `language: "Python"`, `engine: "vertebra-http"`, `type: "emerging"`, `mode: "standard"` (omits `completeness` per HttpArena gRPC rules), `maintainers: ["cofin"]`, `tests: ["unary-grpc", "unary-grpc-tls"]`.
    - `app.py` + `launcher.py`: uses `GrpcServiceRegistry`[^grpc-registry] to serve `/benchmark.BenchmarkService/GetSum` with `SumRequest` and `SumReply` implementing `SerializeToString` and `FromString` (so `_is_protobuf_type` selects native protobuf on `content-type: application/grpc`) on `:8080` (`VERTEBRA_H2C=1`) and `:8443` (TLS when certs exist).
  - Type-check isolation (`pyproject.toml`): exclude `^tools/benchmarks/external/` from bulk `[tool.mypy]` so standalone `app.py`/`launcher.py` files never collide with duplicate-module errors during `make lint-all`, while running separate per-entry `mypy` checks in each task and `make bench-external-check`.
- **The Benchmarker v2 Package (`tools/benchmarks/external/the_benchmarker/python/vertebra/`)**[^research-tfb]:
  - `config.yaml`: explicit `specs: v2`, `reviewers: [cofin]`, `framework: {website, github: cofin/vertebra, version, engines: [vertebra]}`, and `language.engines.vertebra.command` launching `vtb run server:app --host 0.0.0.0 --port 3000 --workers $(nproc) --no-banner` with `VERTEBRA_ACCESS_LOG=0`.
  - `pyproject.toml`: PEP 621 manifest declaring `vertebra-core` so upstream `python/Dockerfile` (`pip install .`) builds directly.
  - `server.py`: self-contained `Vertebra` app on port `3000` passing all `.spec/v2/{routing,serialization,deserialization,upload}.feature` requirements (`GET /`, `GET /user/{id}` 8 ASCII digits, `POST /user`, `GET /serialization?seed=` raw query validation + 100 objects, `POST /deserialization` `415` before parse + no query string + 100-item `int`/integral `float` checksum, `POST /upload` `415` before parse + `boundary` validation + exact 1 `"file"` upload ignoring `filename=""` + 256 KiB+ SHA-256).
- **Local Archived TFB Suite (`tools/benchmarks/external/techempower/frameworks/Python/vertebra/`)**[^research-tfb]:
  - `benchmark_config.json`: `"framework": "vertebra"` with 3 entries: `"default"` (`vertebra.dockerfile`, native `vertebra-postgres` + SHM `LeaseBroker`, `orm: Raw`), `"vertebra-ft"` (`vertebra-ft.dockerfile`, `3.14t`/`3.15t` free-threaded + `vertebra-postgres`, `orm: Raw`), and `"vertebra-sqlspec"` (`vertebra-sqlspec.dockerfile`, `SQLSpec` + `vertebra-postgres`, `orm: Micro`). All 3 specify `port: 8080`, `approach: "Realistic"`, `classification: "Micro"`, `database: "Postgres"`, `webserver: "None"`, and all 7 URLs.
  - `app.py`: self-contained TFB app (zero `tools.*` imports) bridging `PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE` and `VTB_BENCH_DB_ADAPTER` / `VTB_BENCH_BROKER_MODE`, paired with the 3 Dockerfiles setting `VERTEBRA_SERVER_HEADER=vertebra`, `VERTEBRA_H1_PIPELINE_FLUSH=1`, and `ARG INSTALL_SOURCE=pypi|source`.

### Non-Goals / Out-of-Scope

- Do not open upstream PRs from automation or add benchmark code to `src/py/vertebra/`.
- Do not add `vertebra-ft`, `vertebra-rsgi`, `vertebra-sqlspec`, or `vertebra-alchemy` under `http_arena/`, or `vertebra-asyncpg`, `vertebra-psycopg`, or `vertebra-alchemy` under `techempower/`.
- Do not hardcode `/json` bytes or render HttpArena Standard-mode `/fortunes` via Python string concatenation.

### Failure Modes & Invariants

- Every HttpArena `meta.json` uses exact upstream keys and profile names from `scripts/lib/profiles.sh` with zero obsolete keys (`league`, `name`, `profiles`).
- Every TFB test key maps 1:1 to `<framework>.dockerfile` (`default`) or `<test_key>.dockerfile`.
- Every `Dockerfile` validates `INSTALL_SOURCE` (`pypi` or `source`) at build time and fails fast on unknown values.
- Zero external entrypoint files import from `tools.*` or parent paths.

## 3. Documentation & OKF Knowledge Plan

Build and validation commands live in package-local `README.md` files under `tools/benchmarks/external/` and in `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` (`ch04:t02`). Public `docs/` pages are excluded from this PR.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Files / Tests |
| --- | --- | --- |
| `R6` HttpArena `vertebra` flagship entry + `README.md` | `ch03:t01` | `tools/benchmarks/external/http_arena/README.md`, `frameworks/vertebra/**` |
| `R6` HttpArena `vertebra-asgi` engine & `vertebra-grpc` entries | `ch03:t05` | `tools/benchmarks/external/http_arena/frameworks/{vertebra-asgi,vertebra-grpc}/**` |
| `R7` The Benchmarker v2 port `3000` package | `ch03:t02` | `tools/benchmarks/external/the_benchmarker/python/vertebra/**` |
| `R8` Lean local archived TFB 3-Dockerfile suite | `ch03:t03` | `tools/benchmarks/external/techempower/frameworks/Python/vertebra/**` |
| `R9` External submission contract tests | `ch03:t04` | `src/py/tests/unit/tools/test_external_benchmark_submissions.py` |

## 5. Implementation Plan

- [ ] `ch03:t01` — Create HttpArena `vertebra` flagship entry (`meta.json`, Jinja2 `/fortunes`, full HTTP/1.1/2/3/WS/DB endpoints, `launcher.py`, `Dockerfile`) and `README.md` (tasks/t01-http-arena-submission.md)
- [ ] `ch03:t05` — Create HttpArena `vertebra-asgi` engine entry and `vertebra-grpc` protobuf entry (`benchmark.BenchmarkService/GetSum`) (tasks/t05-http-arena-engine-and-grpc.md)
- [ ] `ch03:t02` — Create PR-ready The Benchmarker v2 package (`config.yaml`, `pyproject.toml`, `server.py`, `README.md`) on port `3000` (tasks/t02-the-benchmarker-v2-submission.md)
- [ ] `ch03:t03` — Create lean local archived TFB reference suite (`benchmark_config.json`, `app.py`, 3 Dockerfiles, `README.md`) (tasks/t03-tfb-local-reference-suite.md)
- [ ] `ch03:t04` — Add offline contract tests validating all external manifests, Dockerfiles, and route edge cases (tasks/t04-external-submission-contract-tests.md)

### Chapter Recovery Checkpoint (`< 60s`)

```bash
uv run --no-sync pytest src/py/tests/unit/tools/test_external_benchmark_submissions.py -q --tb=short && uv run --no-sync ruff check tools/benchmarks/external src/py/tests/unit/tools/test_external_benchmark_submissions.py
```

## 6. Current State & Remaining Plan Snapshot

Chapter 03 is `state: planned`; `ch03:t01`, `ch03:t05`, `ch03:t02`, and `ch03:t03` author separate external directories and run in parallel once Chapters 01–02 finish, followed by `ch03:t04`.
