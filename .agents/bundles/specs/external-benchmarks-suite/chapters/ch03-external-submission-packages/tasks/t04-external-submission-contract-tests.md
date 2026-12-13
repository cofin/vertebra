---
type: Task
id: "ch03:t04"
chapter_id: ch03-external-submission-packages
title: "Add offline contract tests for HttpArena, The Benchmarker v2, and local TFB packages"
description: "Create test_external_benchmark_submissions.py verifying all JSON/YAML manifests, Dockerfile build args, TFB file pairing, and SyncTestClient route behavior across all three external packages."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch03:t01"
  - "ch03:t02"
  - "ch03:t03"
read_set:
  - "tools/benchmarks/external/http_arena/frameworks/vertebra/app.py:1-160"
  - "tools/benchmarks/external/the_benchmarker/python/vertebra/app.py:1-120"
  - "tools/benchmarks/external/techempower/frameworks/Python/vertebra/benchmark_config.json:1-120"
files: []
tests:
  - src/py/tests/unit/tools/test_external_benchmark_submissions.py
estimated_loc: 220
plan_revision: 3
plan_commit: 78303f46
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ch03-spec
    resource: "repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch03-external-submission-packages/spec.md"
    title: "Chapter 03 concrete contracts"
tags:
  - tests
  - http-arena
  - techempower
---

# `ch03:t04` — Add offline contract tests for HttpArena, The Benchmarker v2, and local TFB packages

## Objective & Scope Boundary

Verify every external benchmark manifest, Dockerfile, and route contract in `test_external_benchmark_submissions.py` completely offline without requiring Docker or PostgreSQL[^ch03-spec].

## Bounded Read Manifest

- `tools/benchmarks/external/http_arena/frameworks/**` — `meta.json`, `Dockerfile`, `run.sh`, `app.py`.
- `tools/benchmarks/external/the_benchmarker/python/vertebra/**` — `config.yaml`, `Dockerfile`, `app.py`.
- `tools/benchmarks/external/techempower/frameworks/Python/vertebra/**` — `benchmark_config.json`, `*.dockerfile`, `app.py`.

## Contracts & Edge Cases

- Parse all 6 `meta.json` files in `http_arena` and verify `league`, `type`, `maintainers`, `run.sh` executable/present, and `ARG INSTALL_SOURCE` in every `Dockerfile`.
- Parse `the_benchmarker/python/vertebra/config.yaml` via `pyyaml`, verify `specs` is not `"v1"` and `port == 3000`, and exercise all 6 v2 routes via `SyncTestClient` (including 100-item JSON decode and multipart upload).
- Parse `techempower/frameworks/Python/vertebra/benchmark_config.json`, assert every test key maps to `<framework>.dockerfile` (for `"default"`) or `<test_key>.dockerfile`, and verify `VERTEBRA_SERVER_HEADER=vertebra` and `VERTEBRA_H1_PIPELINE_FLUSH=1` in every Dockerfile.
- Exercise HttpArena's native/ASGI/RSGI apps in-process for dynamic `/json`, full-body `POST /upload`, `/async-db`, and XSS-escaped `/fortunes`.

## Test Matrix

- `test_http_arena_manifests_dockerfiles_and_app_routes`
- `test_the_benchmarker_v2_config_and_six_routes`
- `test_techempower_config_dockerfiles_and_env_headers`

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/tools/test_external_benchmark_submissions.py -q --tb=short
```

## Acceptance Criteria

- All tests in `test_external_benchmark_submissions.py` pass offline with zero skips.
- `ruff check` and `mypy` pass cleanly on `test_external_benchmark_submissions.py`.

[^ch03-spec]: repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch03-external-submission-packages/spec.md
