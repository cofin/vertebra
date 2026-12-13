---
type: Task
id: "ch03:t02"
chapter_id: ch03-external-submission-packages
title: "Create PR-ready The Benchmarker v2 package on port 3000"
description: "Author tools/benchmarks/external/the_benchmarker/python/vertebra/ with config.yaml (v2 default), dual-mode Dockerfile, port 3000 Vertebra app implementing all 6 v2 routes, and README."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - ".agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md:125-175"
  - "tools/benchmarks/apps/data_native.py:1-99"
files:
  - tools/benchmarks/external/the_benchmarker/python/vertebra/README.md
  - tools/benchmarks/external/the_benchmarker/python/vertebra/config.yaml
  - tools/benchmarks/external/the_benchmarker/python/vertebra/Dockerfile
  - tools/benchmarks/external/the_benchmarker/python/vertebra/app.py
tests: []
estimated_loc: 150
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
    title: "The Benchmarker v2 contract"
tags:
  - benchmarks
  - docker
  - python
---

# `ch03:t02` — Create PR-ready The Benchmarker v2 package on port 3000

## Objective & Scope Boundary

Create the PR-ready package for `the-benchmarker/web-frameworks` under `tools/benchmarks/external/the_benchmarker/python/vertebra/` matching `ch03` spec[^ch03-spec] and v2 contract rules[^research-tfb].

## Bounded Read Manifest

- `.agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md` — Mandatory v2 6-route contract on port `3000`.
- `tools/benchmarks/apps/data_native.py` — Native `Vertebra` + `Response` + `msgspec` patterns.

## Contracts & Edge Cases

- `config.yaml`: declares framework metadata (`framework: vertebra`, `language: python`, `port: 3000`) and explicitly omits `specs: v1`.
- `app.py`: self-contained `Vertebra` app (zero `tools.*` imports) covering `GET /` (empty `200`), `GET /user/{id}` (returns `{"id": id}` JSON), `POST /user` (empty `200`), JSON serialize via `encode_json_bytes`, JSON deserialize (100-item `msgspec.Struct` list via `decode_json`), and multipart upload (`MultipartBody[bytes]` / `RequestBody[bytes]` full read).
- `Dockerfile`: binds `0.0.0.0:3000` (`ARG INSTALL_SOURCE=pypi|source`) with `VERTEBRA_WORKERS` scaled to `nproc`.

## Test Matrix

Covered in `ch03:t04` (`test_external_benchmark_submissions.py`).

## Verification

```bash
uv run --no-sync ruff check tools/benchmarks/external/the_benchmarker && uv run --no-sync mypy tools/benchmarks/external/the_benchmarker/python/vertebra/app.py
```

## Acceptance Criteria

- `config.yaml` omits `specs: v1` and configures port `3000`.
- All 6 v2 routes respond cleanly when tested in-process via `SyncTestClient`.

[^ch03-spec]: repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch03-external-submission-packages/spec.md
[^research-tfb]: repo:.agents/bundles/specs/external-benchmarks-suite/research/techempower-benchmarks_20261213.md
