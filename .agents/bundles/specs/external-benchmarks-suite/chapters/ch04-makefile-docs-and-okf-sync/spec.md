---
type: Spec
kind: Spec
parent_prd: null
parent_flow: external-benchmarks-suite
chapter_id: ch04-makefile-docs-and-okf-sync
title: "Chapter 04: Makefile Targets & OKF Knowledge Sync"
description: "Add Makefile targets (bench-pg-ablation, bench-external-check) and update OKF v0.3 knowledge chapters before single-PR verification, omitting public Zensical docs."
status: stable
state: planned
planning_status: complete
depends_on_chapters:
  - ch01-http-ingress-and-pg-drivers
  - ch02-benchmark-endpoints-and-matrix
  - ch03-external-submission-packages
replan_trigger: null
current_task: "ch04:t01"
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
  - makefile
  - okf-docs
  - benchmarks
sources:
  - id: root-spec
    resource: repo:.agents/bundles/specs/external-benchmarks-suite/spec.md
    title: "Root specification for external-benchmarks-suite"
  - id: makefile
    resource: repo:Makefile
    title: "Canonical build, lint, test, and benchmark Makefile targets"
  - id: okf-bench
    resource: repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
    title: "Benchmark suite and free-threaded OKF knowledge chapter"
  - id: okf-http
    resource: repo:.agents/bundles/knowledge/architecture/http/ingress-and-routing.md
    title: "HTTP ingress and routing OKF knowledge chapter"
---

# Chapter 04: Makefile Targets & OKF Knowledge Sync

<!-- truth: start -->
- `Makefile` adds `bench-pg-ablation` (runs 2D Postgres ablation matrix via `tools.benchmarks`) and `bench-external-check` (runs offline external submission + driver contract tests).
- Public Zensical documentation under `docs/` and `zensical.toml` is intentionally excluded from this PR.
- `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` and `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md` are updated in present tense with `sources:` and `[^id]:` footnotes.
- Chapter closeout runs `make lint-all`, `flow okf validate`, `make bench-external-check`, and `make check` before PR creation.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Chapter 04 delivers `R9` (`Makefile` targets and OKF knowledge updates) from the root spec[^root-spec] and closes `[0/3 files documented]`.

## 2. Requirements, Concrete Contracts & Architecture

### Concrete Contracts

- **`Makefile` (`Makefile`)**[^makefile]:
  - `bench-pg-ablation`: depends on `build`, then executes `uv run --no-sync --group bench --group postgres-bench python -m tools.benchmarks run -t pg-ablation -s http_arena_db ${BENCH_ARGS}`.
  - `bench-external-check`: runs offline `uv run --no-sync pytest src/py/tests/unit/tools/test_external_bench_drivers.py src/py/tests/unit/tools/test_external_benchmark_submissions.py -q --tb=short` (no Docker or live Postgres required).
- **OKF Knowledge Chapters**[^okf-bench][^okf-http]:
  - Update `benchmarks-and-free-threaded.md` with `AsyncpgWorldDriver` / `PsycopgAsyncWorldDriver`, `/fortunes` / `/async-db` endpoints, `8171`–`8178` targets, `tools/benchmarks/external/`, and `Makefile` targets.
  - Update `ingress-and-routing.md` with `ServerConfig.server_header` (`VERTEBRA_SERVER_HEADER`) and `ServerConfig.h1_pipeline_flush` (`VERTEBRA_H1_PIPELINE_FLUSH`).

### Non-Goals / Out-of-Scope

- No public Zensical documentation pages under `docs/` or navigation edits in `zensical.toml` in this PR.
- Do not record synthetic or unverified throughput numbers in knowledge files.

### Failure Modes & Invariants

- `flow okf validate` must report `0 errors` after updating OKF knowledge chapters.

## 3. Documentation & OKF Knowledge Plan

Chapter 04 owns the 3 non-public files listed in root `spec.md` Section 3 (`Makefile`, `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md`, `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md`).

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Files / Tests |
| --- | --- | --- |
| `R9` `Makefile` targets | `ch04:t01` | `Makefile` |
| `R9` OKF knowledge sync & PR gate | `ch04:t02` | `benchmarks-and-free-threaded.md`, `ingress-and-routing.md` |

## 5. Implementation Plan

- [ ] `ch04:t01` — Add `Makefile` benchmark targets (`bench-pg-ablation`, `bench-external-check`) (tasks/t01-makefile-and-docs.md)
- [ ] `ch04:t02` — Update OKF knowledge chapters and run full verification gate before PR (tasks/t02-okf-knowledge-and-verification.md)

### Chapter Recovery Checkpoint (`< 60s`)

```bash
uv run --no-sync pytest src/py/tests/unit/tools/test_external_bench_drivers.py src/py/tests/unit/tools/test_external_benchmark_submissions.py -q --tb=short && flow okf validate
```

## 6. Current State & Remaining Plan Snapshot

Chapter 04 is `state: planned`; `ch04:t01` runs first, followed by `ch04:t02` and final `/flow:finish` closeout for the single PR.

[^root-spec]: `.agents/bundles/specs/external-benchmarks-suite/spec.md` — Root specification for `external-benchmarks-suite`.
[^makefile]: `Makefile` — Canonical build, lint, test, and benchmark `Makefile` targets.
[^okf-bench]: `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` — Benchmark suite and free-threaded OKF knowledge chapter.
[^okf-http]: `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md` — HTTP ingress and routing OKF knowledge chapter.
