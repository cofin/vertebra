---
type: Concept
title: "Planner Notes: ch03 External Submission Packages"
description: "Task summary and file inventory for external-benchmarks-suite chapter 3."
status: draft
tags:
  - benchmarks
  - planner-notes
generated:
  by: black-belt/0.3
  at: "2026-12-13T22:25:00Z"
sources:
  - id: ch03-spec
    resource: repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch03-external-submission-packages/spec.md
    title: "Chapter 3 specification"
---

# Planner Notes: ch03 External Submission Packages

## Files Written

- `chapters/ch03-external-submission-packages/spec.md`
- `chapters/ch03-external-submission-packages/tasks/t01-http-arena-submission.md`
- `chapters/ch03-external-submission-packages/tasks/t05-http-arena-engine-and-grpc.md`
- `chapters/ch03-external-submission-packages/tasks/t02-the-benchmarker-v2-submission.md`
- `chapters/ch03-external-submission-packages/tasks/t03-tfb-local-reference-suite.md`
- `chapters/ch03-external-submission-packages/tasks/t04-external-submission-contract-tests.md`

## Task Summaries

- `ch03:t01`: Exclude `^tools/benchmarks/external/` in `pyproject.toml` `[tool.mypy]`, and create `tools/benchmarks/external/http_arena/README.md` and `frameworks/vertebra/` matching HttpArena's `meta.json` schema, Jinja2 `/fortunes`, 9-column `/async-db`, `POST /json?k=`, TLS `POST /echo`, static mount, `/ws`, and multi-port `launcher.py`.
- `ch03:t05`: Create HttpArena `frameworks/vertebra-asgi/` (`engine` + `import_optional("asyncpg")`) and `frameworks/vertebra-grpc/` (`GrpcServiceRegistry` serving `benchmark.BenchmarkService/GetSum` with native protobuf `SerializeToString`/`FromString`).
- `ch03:t02`: Create `tools/benchmarks/external/the_benchmarker/python/vertebra/` (`config.yaml` with `specs: v2`, `pyproject.toml`, `server.py` passing `.spec/v2/*.feature`, `README.md`).
- `ch03:t03`: Create `tools/benchmarks/external/techempower/frameworks/Python/vertebra/` (`benchmark_config.json`, `app.py`, `README.md`, and 3 Dockerfiles: `vertebra.dockerfile`, `vertebra-ft.dockerfile`, `vertebra-sqlspec.dockerfile`).
- `ch03:t04`: Add `test_external_benchmark_submissions.py` verifying manifests, Dockerfiles, zero `tools.*` imports, and offline route contracts across all three packages.

## Root Spec Issues

None

## Open Questions

None
