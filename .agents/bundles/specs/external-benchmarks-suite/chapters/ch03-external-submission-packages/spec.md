---
type: Spec
kind: Spec
parent_prd: null
parent_flow: external-benchmarks-suite
chapter_id: ch03-external-submission-packages
title: "Chapter 03: HttpArena, The Benchmarker v2 & Local Archived TFB Packages"
description: "Author PR-ready external benchmark packages under tools/benchmarks/external/ for HttpArena (frameworks, free-threaded, engines, and ORM entries), The Benchmarker v2 (port 3000, 6 routes), and local archived TFB (6 Dockerfiles), backed by offline manifest and route contract tests."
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
  - http-arena
  - techempower
  - benchmarks
  - docker
  - postgres
sources:
  - id: root-spec
    resource: repo:.agents/bundles/specs/external-benchmarks-suite/spec.md
    title: "Root specification for external-benchmarks-suite"
  - id: research-tfb
    resource: repo:.agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md
    title: "Primary-Source Audit: TechEmpower Status, Requirements, and Active Alternatives"
  - id: data-backend
    resource: repo:tools/benchmarks/apps/_data_backend.py::DataBackend
    title: "Shared benchmark backend and query helpers"
  - id: db-postgres
    resource: repo:tools/benchmarks/apps/db/postgres.py::PostgresWorldDriver
    title: "Native PostgreSQL, asyncpg, and psycopg WorldDrivers"
  - id: app-native
    resource: repo:tools/benchmarks/apps/data_native.py::create_native_data_app
    title: "Vertebra native benchmark application"
---

# Chapter 03: HttpArena, The Benchmarker v2 & Local Archived TFB Packages

<!-- truth: start -->
- `tools/benchmarks/external/http_arena/frameworks/` houses self-contained PR-ready entries for `vertebra` (`frameworks` + `vertebra-postgres`), `vertebra-ft` (`3.14t`/`3.15t` + `vertebra-postgres`), `vertebra-asgi` & `vertebra-rsgi` (`engines` + `asyncpg`), and `vertebra-sqlspec` & `vertebra-alchemy`, each with `meta.json`, `app.py`, dual-mode `Dockerfile`, and `run.sh`.
- `tools/benchmarks/external/the_benchmarker/python/vertebra/` implements the mandatory v2 contract on port `3000` (`GET /`, `GET /user/{id}`, `POST /user`, JSON serialize, JSON decode 100 items, multipart upload) with `config.yaml` omitting `specs: v1` and zero `tools.*` imports.
- `tools/benchmarks/external/techempower/frameworks/Python/vertebra/` implements `benchmark_config.json`, self-contained `app.py` (zero `tools.*` imports), and 6 Dockerfiles (`vertebra`, `vertebra-ft`, `vertebra-asyncpg`, `vertebra-psycopg`, `vertebra-sqlspec`, `vertebra-alchemy`) with `VERTEBRA_SERVER_HEADER=vertebra` and `VERTEBRA_H1_PIPELINE_FLUSH=1`.
- Every Dockerfile supports `ARG INSTALL_SOURCE=pypi|source` so PyPI-based upstream PRs build directly from each entry's folder with zero `../../` or `tools.*` runtime dependencies while `INSTALL_SOURCE=source` builds from repo context.
- `test_external_benchmark_submissions.py` verifies all manifests, Dockerfiles, routes, XSS escaping, dynamic JSON encoding (`encode_json_bytes`), and full-body upload reads offline.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Chapter 03 delivers `R6`, `R7`, `R8`, and the submission contract portion of `R9` from the root spec[^root-spec] using the verified upstream requirements in the research audit[^research-tfb].

## 2. Requirements, Concrete Contracts & Architecture

### Concrete Contracts

- **HttpArena Package (`tools/benchmarks/external/http_arena/`)**[^research-tfb]:
  - Six self-contained entry directories under `frameworks/`: `vertebra`, `vertebra-ft`, `vertebra-asgi`, `vertebra-rsgi`, `vertebra-sqlspec`, `vertebra-alchemy` (each folder can be copied 1:1 into `http-arena/HttpArena/frameworks/<name>/` with zero `tools.*` or `../../` runtime dependencies).
  - Each `app.py` follows the contract patterns in `DataBackend`[^data-backend], `PostgresWorldDriver`[^db-postgres], and `create_native_data_app`[^app-native], reading `DATABASE_URL` / `PG*`, `/data/dataset.json` (falling back cleanly to a deterministic fixture when absent in local tests), TLS cert paths (`TLS_CERT`, `TLS_KEY`), and ports (`8080` HTTP/1.1, `8081` HTTPS, `8082` `h2c`, `8443` H2/H3 TLS). Implements plaintext, pipelined, `/json` dynamic serialization of `/data/dataset.json` via `vertebra.utils.serializers.encode_json_bytes`, `POST /upload` consuming the full `RequestBody[bytes]` / ASGI `receive()` stream and returning byte count, `/async-db`, `/fortunes` (200-row query + synthetic row + sort + `html.escape`), and unary gRPC (`vertebra.rpc.ProcedureService/get_json` and `get_async_db` via `Procedure` on `VERTEBRA_H2C=1` port `8082` and TLS HTTP/2 port `8443`, dispatched in `run.sh` by `PROFILE`).
  - Each `meta.json` specifies `name`, `display_name`, `language: "python"`, `league` (`"frameworks"` or `"engines"`), `type` (`"flagship"` for `vertebra` / `"emerging"` for `vertebra-ft` and variants), `maintainers`, and `profiles`.
- **The Benchmarker v2 Package (`tools/benchmarks/external/the_benchmarker/python/vertebra/`)**[^research-tfb]:
  - `config.yaml`: framework metadata (`language: python`, `framework: vertebra`, `version`) without `specs: v1`.
  - `app.py`: self-contained `Vertebra` app (zero `tools.*` imports) bound to `0.0.0.0:3000` serving `GET /` (empty `200`), `GET /user/{id}` (`200` JSON `{"id": id}`), `POST /user` (empty `200`), JSON serialize via `encode_json_bytes`, JSON deserialize 100-item payload via `decode_json`, and multipart upload via `MultipartBody[bytes]` / `RequestBody[bytes]`.
  - `Dockerfile`: `ARG INSTALL_SOURCE=pypi|source` building/running `vtb run app:app --host 0.0.0.0 --port 3000`.
- **Local Archived TFB Suite (`tools/benchmarks/external/techempower/frameworks/Python/vertebra/`)**[^research-tfb]:
  - `benchmark_config.json`: `"framework": "vertebra"` and `"tests"` map for `"default"` (`vertebra.dockerfile`, `vertebra-postgres` + `LeaseBroker`, `orm: Raw`), `"vertebra-ft"` (`vertebra-ft.dockerfile`, `3.14t`/`3.15t` + `vertebra-postgres`, `orm: Raw`), `"vertebra-asyncpg"` (`vertebra-asyncpg.dockerfile`, `orm: Raw`), `"vertebra-psycopg"` (`vertebra-psycopg.dockerfile`, `orm: Raw`), `"vertebra-sqlspec"` (`vertebra-sqlspec.dockerfile`, `orm: Micro`), and `"vertebra-alchemy"` (`vertebra-alchemy.dockerfile`, `orm: Full`). All entries configure `port: 8080`, `approach: Realistic`, `database: Postgres`, and all 7 URL keys (`/json`, `/plaintext`, `/db`, `/queries?queries=`, `/fortunes`, `/updates?queries=`, `/cached-queries?count=`).
  - `app.py`: self-contained standalone TFB runner adapter (zero `tools.*` runtime imports) bridging TFB env vars (`PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE`) and `VTB_BENCH_DB_ADAPTER` / `VTB_BENCH_BROKER_MODE`, launched via `vtb run app:app --host 0.0.0.0 --port 8080 --topology shm --workers <N>` (or `--topology embedded --threads <N>` for `vertebra-ft`) with `VERTEBRA_SERVER_HEADER=vertebra` and `VERTEBRA_H1_PIPELINE_FLUSH=1`.

### Non-Goals / Out-of-Scope

- Do not open upstream PRs from automation or modify `src/py/vertebra/` package data.
- Do not hardcode `JSON` responses or inspect `Content-Length` without reading request bodies.

### Failure Modes & Invariants

- Test key `"default"` maps to `vertebra.dockerfile` (`<framework>.dockerfile`), and every named test `<k>` maps 1:1 to `<k>.dockerfile`, enforced by `test_external_benchmark_submissions.py`.
- All Dockerfiles validate `INSTALL_SOURCE` (`pypi` or `source`) at build time and fail fast on unknown values, with zero runtime imports from `tools.*` inside container `app.py` entrypoints.

## 3. Documentation & OKF Knowledge Plan

Usage instructions and dual-mode Docker commands live in package-local `README.md` files under `tools/benchmarks/external/` and in `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` (`ch04:t02`). Public `docs/` pages are excluded from this PR.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Files / Tests |
| --- | --- | --- |
| `R6` HttpArena submission package | `ch03:t01` | `tools/benchmarks/external/http_arena/**` |
| `R7` The Benchmarker v2 package | `ch03:t02` | `tools/benchmarks/external/the_benchmarker/python/vertebra/**` |
| `R8` Local archived TFB package | `ch03:t03` | `tools/benchmarks/external/techempower/frameworks/Python/vertebra/**` |
| `R9` External submission contract tests | `ch03:t04` | `src/py/tests/unit/tools/test_external_benchmark_submissions.py` |

## 5. Implementation Plan

- [ ] `ch03:t01` — Create PR-ready HttpArena package covering `vertebra`, `vertebra-ft`, `vertebra-asgi`, `vertebra-rsgi`, `vertebra-sqlspec`, and `vertebra-alchemy` (tasks/t01-http-arena-submission.md)
- [ ] `ch03:t02` — Create PR-ready The Benchmarker v2 package on port `3000` (tasks/t02-the-benchmarker-v2-submission.md)
- [ ] `ch03:t03` — Create local archived TFB reference suite with 6 PostgreSQL/runtime permutations (tasks/t03-tfb-local-reference-suite.md)
- [ ] `ch03:t04` — Add offline contract tests validating all external manifests, Dockerfiles, and routes (tasks/t04-external-submission-contract-tests.md)

### Chapter Recovery Checkpoint (`< 60s`)

```bash
uv run --no-sync pytest src/py/tests/unit/tools/test_external_benchmark_submissions.py -q --tb=short && uv run --no-sync ruff check tools/benchmarks/external src/py/tests/unit/tools/test_external_benchmark_submissions.py
```

## 6. Current State & Remaining Plan Snapshot

Chapter 03 is `state: planned`; `ch03:t01`, `ch03:t02`, and `ch03:t03` create disjoint external directories and execute in parallel once Chapters 01–02 finish, followed by `ch03:t04`.

[^root-spec]: `.agents/bundles/specs/external-benchmarks-suite/spec.md` — Root specification for `external-benchmarks-suite`.
[^research-tfb]: `.agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md` — Primary-Source Audit: TechEmpower Status, Requirements, and Active Alternatives.
[^data-backend]: `tools/benchmarks/apps/_data_backend.py::DataBackend` — Shared benchmark backend and query helpers.
[^db-postgres]: `tools/benchmarks/apps/db/postgres.py::PostgresWorldDriver` — Native PostgreSQL, asyncpg, and psycopg `WorldDriver`s.
[^app-native]: `tools/benchmarks/apps/data_native.py::create_native_data_app` — Vertebra native benchmark application.
