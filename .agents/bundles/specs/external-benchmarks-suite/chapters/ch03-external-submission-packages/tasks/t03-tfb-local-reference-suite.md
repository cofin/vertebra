---
type: Task
id: "ch03:t03"
chapter_id: ch03-external-submission-packages
title: "Create local archived TechEmpower reference suite with 6 Postgres/runtime permutations"
description: "Author tools/benchmarks/external/techempower/frameworks/Python/vertebra/ with benchmark_config.json, app.py, README.md, and 6 Dockerfiles (default, vertebra-ft, vertebra-asyncpg, vertebra-psycopg, vertebra-sqlspec, vertebra-alchemy)."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: []
read_set:
  - ".agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md:50-130"
  - "tools/benchmarks/apps/data_native.py:1-99"
  - "tools/benchmarks/apps/db/postgres.py:1-120"
files:
  - tools/benchmarks/external/techempower/frameworks/Python/vertebra/README.md
  - tools/benchmarks/external/techempower/frameworks/Python/vertebra/benchmark_config.json
  - tools/benchmarks/external/techempower/frameworks/Python/vertebra/app.py
  - tools/benchmarks/external/techempower/frameworks/Python/vertebra/vertebra.dockerfile
  - tools/benchmarks/external/techempower/frameworks/Python/vertebra/vertebra-ft.dockerfile
  - tools/benchmarks/external/techempower/frameworks/Python/vertebra/vertebra-asyncpg.dockerfile
  - tools/benchmarks/external/techempower/frameworks/Python/vertebra/vertebra-psycopg.dockerfile
  - tools/benchmarks/external/techempower/frameworks/Python/vertebra/vertebra-sqlspec.dockerfile
  - tools/benchmarks/external/techempower/frameworks/Python/vertebra/vertebra-alchemy.dockerfile
tests: []
estimated_loc: 380
plan_revision: 3
plan_commit: 78303f46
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

# `ch03:t03` — Create local archived TechEmpower reference suite with 6 Postgres/runtime permutations

## Objective & Scope Boundary

Create the local archived `tfb` reference suite under `tools/benchmarks/external/techempower/frameworks/Python/vertebra/` matching `ch03` spec[^ch03-spec] and TFB rules[^research-tfb].

## Bounded Read Manifest

- `.agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md` — `benchmark_config.json`, Dockerfile naming, `tfb --mode verify`, and header rules.
- `tools/benchmarks/apps/data_native.py` — Native data app endpoints.
- `tools/benchmarks/apps/db/postgres.py` — PostgreSQL driver options.

## Symbol & Signature Contracts

Reference `ch03-external-submission-packages/spec.md`[^ch03-spec]:

- `benchmark_config.json`: `"framework": "vertebra"`, `"tests"` array with `"default"` (`vertebra.dockerfile`, `orm: Raw`), `"vertebra-ft"` (`vertebra-ft.dockerfile`, `orm: Raw`), `"vertebra-asyncpg"` (`vertebra-asyncpg.dockerfile`, `orm: Raw`), `"vertebra-psycopg"` (`vertebra-psycopg.dockerfile`, `orm: Raw`), `"vertebra-sqlspec"` (`vertebra-sqlspec.dockerfile`, `orm: Micro`), and `"vertebra-alchemy"` (`vertebra-alchemy.dockerfile`, `orm: Full`).
- Each entry specifies `port: 8080`, `approach: "Realistic"`, `classification: "Micro"`, `database: "Postgres"`, `webserver: "None"`, and all 7 URLs (`/json`, `/plaintext`, `/db`, `/queries?queries=`, `/fortunes`, `/updates?queries=`, `/cached-queries?count=`).
- `app.py`: self-contained TFB runner adapter (zero `tools.*` imports) bridging `PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE` and `VTB_BENCH_DB_ADAPTER` / `VTB_BENCH_BROKER_MODE`, launched via `vtb run app:app --host 0.0.0.0 --port 8080` (`--topology shm --workers <N>` with `VTB_BENCH_BROKER_MODE=shm_broker` for `default`, `vertebra-sqlspec`, `vertebra-alchemy`), and enabling `VERTEBRA_SERVER_HEADER=vertebra` + `VERTEBRA_H1_PIPELINE_FLUSH=1` in the Dockerfiles.

## Edge Cases & Error Semantics

- `"default"` maps to `vertebra.dockerfile` (`<framework>.dockerfile`); every named test `<k>` maps 1:1 to `<k>.dockerfile`.
- `default` (`vertebra.dockerfile`), `vertebra-sqlspec`, and `vertebra-alchemy` launch with `vtb run app:app --host 0.0.0.0 --port 8080 --topology shm --workers <N>` and `VTB_BENCH_BROKER_MODE=shm_broker` (activating `LeaseBroker` over `VERTEBRA_BROKER_SHM_FD`); `vertebra-ft` runs single-process multi-thread (`--topology embedded --workers 0 --threads <N>`) on `3.14t`/`3.15t`.
- `vertebra-asyncpg` and `vertebra-psycopg` explicitly pin Python `3.12`/`3.13` (`<3.14`).

## Public-Seam Test Blueprint

Covered in `ch03:t04` (`test_external_benchmark_submissions.py`).

## Verification

```bash
uv run --no-sync ruff check tools/benchmarks/external/techempower && uv run --no-sync mypy tools/benchmarks/external/techempower/frameworks/Python/vertebra/app.py
```

## Acceptance Criteria

- `benchmark_config.json` parses cleanly and maps every test key to its exact Dockerfile.
- All 6 Dockerfiles expose port `8080`, set `VERTEBRA_SERVER_HEADER=vertebra`, set `VERTEBRA_H1_PIPELINE_FLUSH=1`, and support `ARG INSTALL_SOURCE=pypi|source`.

[^ch03-spec]: repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch03-external-submission-packages/spec.md
[^research-tfb]: repo:.agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md
