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
- `Makefile` adds `bench-pg-ablation` (runs the PostgreSQL SHM ablation preset via `tools.benchmarks` with `$${BENCH_ARGS:-}`) and `bench-external-check` (runs per-entry `mypy` and offline external submission and driver contract tests).
- Public Zensical documentation under `docs/` and `zensical.toml` is excluded from this PR.
- `AGENTS.md`, `.agents/bundles/knowledge/workflow.md`, `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md`, and `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md` are updated in present tense using `sources:` frontmatter with inline `[^id]` citations and zero manual `[^id]:` body blocks.
- Chapter closeout runs `make lint-all`, `make review-check`, `bb okf validate --strict`, `make bench-external-check`, and `make check` before PR creation.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Chapter 04 delivers `R9` (`Makefile` targets, `DOC-08` command sync, and OKF knowledge updates) from the root spec[^root-spec] and closes `[0/5 files documented]`.

## 2. Requirements, Concrete Contracts & Architecture

### Concrete Contracts

- **`Makefile` (`Makefile`)**[^makefile]:
  - `bench-pg-ablation`: depends on `build`, then executes `uv run --no-sync --group bench --group postgres-bench python -m tools.benchmarks run -t pg-ablation -s http_arena_db $${BENCH_ARGS:-}`.
  - `bench-external-check`: runs per-entry `mypy` over each standalone submission under `tools/benchmarks/external/` plus offline `uv run --no-sync pytest src/py/tests/unit/tools/test_external_bench_drivers.py src/py/tests/unit/tools/test_external_benchmark_submissions.py -q --tb=short` (no Docker or live Postgres required).
- **`AGENTS.md`, `workflow.md` & OKF Knowledge Chapters**[^okf-bench][^okf-http]:
  - Add `bench-pg-ablation` and `bench-external-check` to `AGENTS.md` and `.agents/bundles/knowledge/workflow.md` (`DOC-08` parity with `Makefile`).
  - Update `benchmarks-and-free-threaded.md` with `psycopg[binary,pool]` in `postgres-bench`, `AsyncpgWorldDriver` / `PsycopgAsyncWorldDriver`, SQLSpec `ProxyAsyncConfig` SHM ablation (`8171`–`8175`), `/fortunes` / `/async-db` endpoints, lean `tools/benchmarks/external/` packages (`http_arena`, `the_benchmarker`, `techempower`), and `Makefile` targets.
  - Update `ingress-and-routing.md` with `ServerConfig.server_header` (`VERTEBRA_SERVER_HEADER`), `dispatch_request` `apply_server_header`, and `ServerConfig.h1_pipeline_flush` (`VERTEBRA_H1_PIPELINE_FLUSH`).

### Non-Goals / Out-of-Scope

- No public Zensical documentation pages under `docs/` or navigation edits in `zensical.toml` in this PR.
- Do not record synthetic or unverified throughput numbers in knowledge files.

### Failure Modes & Invariants

- `bb okf validate --strict` reports `0 errors` after updating OKF knowledge chapters.

## 3. Documentation & OKF Knowledge Plan

Chapter 04 owns the 5 files listed in root `spec.md` Section 3 (`Makefile`, `AGENTS.md`, `.agents/bundles/knowledge/workflow.md`, `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md`, `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md`).

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Files / Tests |
| --- | --- | --- |
| `R9` `Makefile` targets | `ch04:t01` | `Makefile` |
| `R9` `AGENTS.md`, `workflow.md`, OKF knowledge sync & PR checks | `ch04:t02` | `AGENTS.md`, `workflow.md`, `benchmarks-and-free-threaded.md`, `ingress-and-routing.md` |

## 5. Implementation Plan

- [ ] `ch04:t01` — Add `Makefile` benchmark targets (`bench-pg-ablation`, `bench-external-check`) (tasks/t01-makefile-and-docs.md)
- [ ] `ch04:t02` — Update OKF knowledge chapters and run final verification checks before PR (tasks/t02-okf-knowledge-and-verification.md)

### Chapter Recovery Checkpoint (`< 60s`)

```bash
uv run --no-sync pytest src/py/tests/unit/tools/test_external_bench_drivers.py src/py/tests/unit/tools/test_external_benchmark_submissions.py -q --tb=short && bb okf validate --strict
```

## 6. Current State & Remaining Plan Snapshot

Chapter 04 is `state: planned`; `ch04:t01` runs first, followed by `ch04:t02` and final closeout for the single PR.
