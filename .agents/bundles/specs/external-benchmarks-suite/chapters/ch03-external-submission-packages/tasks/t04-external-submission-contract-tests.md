---
type: Task
id: "ch03:t04"
chapter_id: ch03-external-submission-packages
title: "Add offline contract tests for HttpArena, The Benchmarker v2, and local TFB packages"
description: "Create test_external_benchmark_submissions.py verifying all manifests, Dockerfiles, zero tools.* imports, HttpArena routes/gRPC/Jinja2, The Benchmarker v2 .spec/v2 edge cases, and TFB routes offline."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch03:t01"
  - "ch03:t05"
  - "ch03:t02"
  - "ch03:t03"
read_set:
  - "tools/benchmarks/external/http_arena/frameworks/vertebra/app.py:1-180"
  - "tools/benchmarks/external/http_arena/frameworks/vertebra-grpc/app.py:1-90"
  - "tools/benchmarks/external/the_benchmarker/python/vertebra/server.py:1-160"
  - "tools/benchmarks/external/techempower/frameworks/Python/vertebra/benchmark_config.json:1-90"
files: []
tests:
  - src/py/tests/unit/tools/test_external_benchmark_submissions.py
estimated_loc: 270
plan_revision: 4
plan_commit: 5a018240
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
  - grpc
---

# `ch03:t04` — Add offline contract tests for HttpArena, The Benchmarker v2, and local TFB packages

## Objective & Scope Boundary

Verify every external benchmark manifest, Dockerfile, import boundary, and route contract in `test_external_benchmark_submissions.py` offline without requiring Docker or PostgreSQL[^ch03-spec].

## Bounded Read Manifest

- `tools/benchmarks/external/http_arena/frameworks/{vertebra,vertebra-asgi,vertebra-grpc}/**` — `meta.json`, `Dockerfile`, `launcher.py`, `app.py`, `templates/fortunes.html`.
- `tools/benchmarks/external/the_benchmarker/python/vertebra/**` — `config.yaml`, `pyproject.toml`, `server.py`.
- `tools/benchmarks/external/techempower/frameworks/Python/vertebra/**` — `benchmark_config.json`, 3 `*.dockerfile` files, `app.py`.

## Contracts & Edge Cases

- **Import isolation**: AST-scan every `.py` file under `tools/benchmarks/external/` and assert zero imports from `tools.*`.
- **HttpArena**:
  - Parse all 3 `meta.json` files (`vertebra`, `vertebra-asgi`, `vertebra-grpc`), assert exact schema keys (no `league`, `name`, or `profiles`), assert `engine` entry omits `mode`/`completeness`, assert `vertebra-grpc` omits `completeness`, assert every `tests` key is a valid HttpArena profile name, and assert `ARG INSTALL_SOURCE=pypi` in every `Dockerfile`.
  - Exercise `vertebra/app.py` via `SyncTestClient` across `/baseline11` GET/POST, `/baseline2`, `/pipeline`, `/delay/0`, `/json/{count}?m=`, `POST /json?k=` (array reverse+rotate and `400` on invalid RFC 8259 JSON), and `POST /echo` (bytes and 0-byte body). Also verify `/async-db?min=&max=&limit=` (`{"items": [...], "count": N}` with 9-column items and empty out-of-range response) and `/fortunes` (201 rows, XSS `<script>` escaped to `&lt;script&gt;`, Jinja2 template on disk, `18432..65536` bytes).
  - Exercise `vertebra-asgi/app.py` directly via an ASGI harness. For `vertebra-grpc/app.py`, dispatch an LPM-framed `SumRequest` (including negative `int32` values) through `GrpcServiceRegistry.handle_asgi` with `content-type: application/grpc`, asserting the decoded `SumReply` and `grpc-status: 0` trailer.
- **The Benchmarker v2**:
  - Parse `config.yaml` via `pyyaml`, verify `specs == "v2"`, and verify `pyproject.toml` declares `vertebra-core`. Exercise all 6 routes in `server.py` via `SyncTestClient`: `415` before body parse on `/deserialization` and `/upload`, percent-encoded duplicate `?seed=&%73eed=` rejection, ASCII-only 8-digit `/user/{id}`, 100-item `int`/integral `float` checksum (rejecting `bool`, fractional, or query strings), and multipart upload SHA-256 (0-byte, binary payload, `filename=""` ignored, duplicate `file` rejected).
- **Local archived TFB**:
  - Parse `benchmark_config.json`, assert exact 3 test keys (`default`, `vertebra-ft`, `vertebra-sqlspec`) map 1:1 to `vertebra.dockerfile`, `vertebra-ft.dockerfile`, and `vertebra-sqlspec.dockerfile`, assert `VERTEBRA_SERVER_HEADER=vertebra`, `VERTEBRA_H1_PIPELINE_FLUSH=1`, and `ARG INSTALL_SOURCE=pypi`, and exercise all 7 routes in `app.py` via `SyncTestClient`.

## Test Matrix

- `test_external_apps_have_no_tools_imports` (`@pytest.mark.parametrize`)
- `test_http_arena_manifests_dockerfiles_and_routes`
- `test_http_arena_asgi_and_grpc_entries`
- `test_the_benchmarker_v2_config_and_gherkin_contracts`
- `test_techempower_config_dockerfiles_and_routes`

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/tools/test_external_benchmark_submissions.py -q --tb=short
```

## Acceptance Criteria

- All tests in `test_external_benchmark_submissions.py` pass offline with zero skips.
- `ruff check` and `mypy` pass cleanly on `test_external_benchmark_submissions.py`.
