---
type: Task
id: "ch04:t02"
chapter_id: ch04-makefile-docs-and-okf-sync
title: "Sync OKF knowledge chapters and run final PR verification"
description: "Update AGENTS.md, workflow.md, benchmarks-and-free-threaded.md, and ingress-and-routing.md with new Makefile targets, ingress controls, PostgreSQL SHM ablation matrix, and lean external packages, then run final OKF, lint, and review checks."
status: stable
state: pending
priority: P1
verification_strategy: documentation_validation
worksheet_format: compact
depends_on:
  - "ch04:t01"
read_set:
  - "AGENTS.md:30-80"
  - ".agents/bundles/knowledge/workflow.md:1-120"
  - ".agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md:138-290"
  - ".agents/bundles/knowledge/architecture/http/ingress-and-routing.md:1-160"
files:
  - AGENTS.md
  - .agents/bundles/knowledge/workflow.md
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
  - .agents/bundles/knowledge/architecture/http/ingress-and-routing.md
tests: []
estimated_loc: 115
plan_revision: 4
plan_commit: 5a018240
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ch04-spec
    resource: "repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch04-makefile-docs-and-okf-sync/spec.md"
    title: "Chapter 04 concrete contracts"
  - id: okf-bench
    resource: "repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md"
    title: "Benchmark suite OKF knowledge chapter"
  - id: okf-http
    resource: "repo:.agents/bundles/knowledge/architecture/http/ingress-and-routing.md"
    title: "HTTP ingress OKF knowledge chapter"
tags:
  - okf-docs
  - benchmarks
  - http-ingress
---

# `ch04:t02` — Sync OKF knowledge chapters and run final PR verification

## Objective & Scope Boundary

Update `AGENTS.md`, `.agents/bundles/knowledge/workflow.md`, `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md`[^okf-bench], and `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md`[^okf-http] in present tense using `sources:` frontmatter with inline `[^id]` citations and zero manual `[^id]:` body blocks, then run final checks per `ch04` spec[^ch04-spec].

## Bounded Read Manifest

- `AGENTS.md` — Quick Verification Commands list (`DOC-08` sync with `Makefile`).
- `.agents/bundles/knowledge/workflow.md` — Canonical `Makefile` commands list (`DOC-08` sync).
- `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` — Benchmark suite, drivers, and `Makefile` targets.
- `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md` — `ServerConfig`, `dispatch_request`, and HTTP/1.1 response pipeline.

## Contracts & Edge Cases

- Keep truth blocks `<= 40` lines, keep zero standalone `---` body rules, and use `sources:` frontmatter with inline `[^id]` citations (zero manual `[^id]:` body blocks).
- Sync `AGENTS.md` and `workflow.md` with `make bench-pg-ablation` and `make bench-external-check`.
- Update `benchmarks-and-free-threaded.md` with `psycopg[binary,pool]` in `postgres-bench`, `AsyncpgWorldDriver`/`PsycopgAsyncWorldDriver`, SQLSpec `ProxyAsyncConfig` SHM ablation (`8171`–`8175`), `/fortunes`/`/async-db`, lean `tools/benchmarks/external/` packages, `bench-pg-ablation`, and `bench-external-check`.
- Update `ingress-and-routing.md` with `VERTEBRA_SERVER_HEADER`, `dispatch_request` `apply_server_header`, and `VERTEBRA_H1_PIPELINE_FLUSH`.

## Test Matrix

Verified by `bb okf validate --strict`, `make lint-all`, `make review-check`, `make rs-test`, `make py-test`, and `make bench-external-check`.

## Verification

```bash
bb okf validate --strict && make lint-all && make review-check && make bench-external-check
```

## Acceptance Criteria

- `bb okf validate --strict` reports `0 errors` and `0 warnings`.
- `make lint-all`, `make review-check`, and `make bench-external-check` pass cleanly, ready for final closeout.
