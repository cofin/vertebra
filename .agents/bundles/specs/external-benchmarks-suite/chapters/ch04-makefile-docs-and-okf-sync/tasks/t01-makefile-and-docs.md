---
type: Task
id: "ch04:t01"
chapter_id: ch04-makefile-docs-and-okf-sync
title: "Add Makefile targets for Postgres ablation and external benchmark checks"
description: "Add bench-pg-ablation and bench-external-check targets to Makefile without modifying public docs."
status: stable
state: pending
priority: P1
verification_strategy: documentation_validation
worksheet_format: compact
depends_on: []
read_set:
  - "Makefile:528-650"
files:
  - Makefile
tests: []
estimated_loc: 25
plan_revision: 4
plan_commit: 5a018240
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ch04-spec
    resource: "repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch04-makefile-docs-and-okf-sync/spec.md"
    title: "Chapter 04 concrete contracts"
  - id: makefile
    resource: "repo:Makefile"
    title: "Makefile benchmark targets"
tags:
  - makefile
  - benchmarks
---

# `ch04:t01` — Add Makefile targets for Postgres ablation and external benchmark checks

## Objective & Scope Boundary

Add `bench-pg-ablation` and `bench-external-check` targets to `Makefile`[^makefile] per `ch04` spec[^ch04-spec], leaving public `docs/` and `zensical.toml` untouched.

## Bounded Read Manifest

- `Makefile` — Existing `bench*` target definitions and `.PHONY` declarations.

## Contracts & Edge Cases

- `bench-pg-ablation`: depends on `build` and runs `uv run --no-sync --group bench --group postgres-bench python -m tools.benchmarks run -t pg-ablation -s http_arena_db $${BENCH_ARGS:-}` (using the `.ONESHELL` `$${BENCH_ARGS:-}` idiom from `bench-run`).
- `bench-external-check`: runs per-entry `mypy` across each standalone package under `tools/benchmarks/external/` followed by offline pytest on `test_external_bench_drivers.py` and `test_external_benchmark_submissions.py`.
- Register both targets in `.PHONY` and `make help` descriptions.

## Test Matrix

Verified by running `make bench-external-check`.

## Verification

```bash
make bench-external-check
```

## Acceptance Criteria

- `make bench-external-check` exits `0` offline.
- `make help` lists `bench-pg-ablation` and `bench-external-check`.
