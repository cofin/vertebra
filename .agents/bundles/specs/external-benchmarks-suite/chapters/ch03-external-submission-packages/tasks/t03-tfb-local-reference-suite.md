---
type: Task
id: "ch03:t03"
chapter_id: ch03-external-submission-packages
title: "Create lean local archived TechEmpower reference suite with 3 Dockerfiles"
description: "Author tools/benchmarks/external/techempower/frameworks/Python/vertebra/ with benchmark_config.json, app.py, README.md, and 3 Dockerfiles (vertebra.dockerfile, vertebra-ft.dockerfile, vertebra-sqlspec.dockerfile)."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: []
read_set:
  - ".agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md:91-115"
  - ".agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md:189-192"
  - "tools/benchmarks/apps/data_native.py:1-99"
  - "tools/benchmarks/apps/db/postgres.py:1-120"
files:
  - tools/benchmarks/external/techempower/frameworks/Python/vertebra/README.md
  - tools/benchmarks/external/techempower/frameworks/Python/vertebra/benchmark_config.json
  - tools/benchmarks/external/techempower/frameworks/Python/vertebra/app.py
  - tools/benchmarks/external/techempower/frameworks/Python/vertebra/vertebra.dockerfile
  - tools/benchmarks/external/techempower/frameworks/Python/vertebra/vertebra-ft.dockerfile
  - tools/benchmarks/external/techempower/frameworks/Python/vertebra/vertebra-sqlspec.dockerfile
tests: []
estimated_loc: 260
plan_revision: 4
plan_commit: 5a018240
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ch03-spec
    resource: "repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch03-external-submission-packages/spec.md"
    title: "Chapter 03 concrete contracts"
  - id: research-tfb
    resource: "repo:.agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md"
    title: "Archived TFB layout and verification contract"
tags:
  - techempower
  - benchmarks
  - docker
  - postgres
---

# `ch03:t03` — Create lean local archived TechEmpower reference suite with 3 Dockerfiles

## Objective & Scope Boundary

Create the lean local archived `tfb` reference suite under `tools/benchmarks/external/techempower/frameworks/Python/vertebra/` matching `ch03` spec[^ch03-spec] and TFB verification rules[^research-tfb].

## Bounded Read Manifest

- `.agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md` — `benchmark_config.json`, Dockerfile naming, `tfb --mode verify`, and header rules.
- `tools/benchmarks/apps/data_native.py` — Native data app endpoints.
- `tools/benchmarks/apps/db/postgres.py` — Native PostgreSQL driver options.

## Symbol & Signature Contracts

Reference `ch03-external-submission-packages/spec.md`[^ch03-spec]:

- `benchmark_config.json`: `"framework": "vertebra"`, `"tests"` array containing 3 entries:
  1. `"default"` (`vertebra.dockerfile`, `orm: "Raw"`, native `vertebra-postgres` + SHM `LeaseBroker`)
  2. `"vertebra-ft"` (`vertebra-ft.dockerfile`, `orm: "Raw"`, free-threaded Python `3.14t`/`3.15t` + `vertebra-postgres`)
  3. `"vertebra-sqlspec"` (`vertebra-sqlspec.dockerfile`, `orm: "Micro"`, `SQLSpec` + `vertebra-postgres`)
- Each entry specifies `port: 8080`, `approach: "Realistic"`, `classification: "Micro"`, `database: "Postgres"`, `webserver: "None"`, and all 7 URLs (`/json`, `/plaintext`, `/db`, `/queries?queries=`, `/fortunes`, `/updates?queries=`, `/cached-queries?count=`).
- `app.py`: self-contained standalone TFB app (zero `tools.*` imports) bridging `PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE` and `VTB_BENCH_DB_ADAPTER` / `VTB_BENCH_BROKER_MODE`, with offline in-memory fallback when no PostgreSQL host is configured so unit tests exercise all 7 routes directly.
- All 3 Dockerfiles expose port `8080`, set `VERTEBRA_SERVER_HEADER=vertebra`, set `VERTEBRA_H1_PIPELINE_FLUSH=1`, and support `ARG INSTALL_SOURCE=pypi|source` (default `pypi`).

## Edge Cases & Error Semantics

- `"default"` maps to `vertebra.dockerfile` (`<framework>.dockerfile`); every named test `<k>` maps 1:1 to `<k>.dockerfile`.
- `default` (`vertebra.dockerfile`) and `vertebra-sqlspec` launch with `vtb run app:app --host 0.0.0.0 --port 8080 --topology shm --workers $(nproc) --no-banner` and `VTB_BENCH_BROKER_MODE=shm_broker`; `vertebra-ft` launches single-process multi-thread (`--topology embedded --workers 0 --threads $(nproc)`) on `3.14t`/`3.15t`.
- `/json` dynamically encodes `{"message": "Hello, World!"}` per request; `/fortunes` escapes HTML via `html.escape(..., quote=True)`.

## Public-Seam Test Blueprint

Covered in `ch03:t04` (`test_external_benchmark_submissions.py`).

## Verification

```bash
uv run --no-sync ruff check tools/benchmarks/external/techempower && uv run --no-sync mypy tools/benchmarks/external/techempower/frameworks/Python/vertebra/app.py
```

## Acceptance Criteria

- `benchmark_config.json` parses cleanly and maps all 3 test keys 1:1 to their exact Dockerfiles.
- All 3 Dockerfiles set `VERTEBRA_SERVER_HEADER=vertebra`, `VERTEBRA_H1_PIPELINE_FLUSH=1`, and `ARG INSTALL_SOURCE=pypi|source`.

## Notes & Discoveries

Only the three high-signal local reference permutations (`default`, `vertebra-ft`, `vertebra-sqlspec`) are kept here; raw `asyncpg`, `psycopg`, and `Advanced Alchemy` comparisons run in the internal `pg-ablation` matrix.
