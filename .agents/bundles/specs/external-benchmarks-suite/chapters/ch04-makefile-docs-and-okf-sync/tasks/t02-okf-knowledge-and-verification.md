---
type: Task
id: "ch04:t02"
chapter_id: ch04-makefile-docs-and-okf-sync
title: "Sync OKF knowledge chapters and run final PR verification"
description: "Update benchmarks-and-free-threaded.md and ingress-and-routing.md with new ingress controls, PostgreSQL ablation matrix, and external packages, and verify OKF + lint gates."
status: stable
state: pending
priority: P1
verification_strategy: documentation_validation
worksheet_format: compact
depends_on:
  - "ch04:t01"
read_set:
  - ".agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md:138-290"
  - ".agents/bundles/knowledge/architecture/http/ingress-and-routing.md:1-160"
files:
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
  - .agents/bundles/knowledge/architecture/http/ingress-and-routing.md
tests: []
estimated_loc: 90
plan_revision: 3
plan_commit: 78303f46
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

Update `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md`[^okf-bench] and `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md`[^okf-http] in present tense with `sources:` and `[^id]:` footnotes, then run final verification per `ch04` spec[^ch04-spec].

## Bounded Read Manifest

- `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` — Benchmark suite, drivers, and `Makefile` targets.
- `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md` — `ServerConfig` and HTTP/1.1 response pipeline.

## Contracts & Edge Cases

- Keep truth blocks `<= 40` lines and preserve zero standalone `---` body rules.
- Update `benchmarks-and-free-threaded.md` with `AsyncpgWorldDriver`/`PsycopgAsyncWorldDriver`, `/fortunes`/`/async-db`, `PG_ABLATION_TARGETS` (`8171`–`8178`), `tools/benchmarks/external/`, `bench-pg-ablation`, and `bench-external-check`.
- Update `ingress-and-routing.md` with `VERTEBRA_SERVER_HEADER` and `VERTEBRA_H1_PIPELINE_FLUSH`.

## Test Matrix

Verified by `flow okf validate`, `make lint-all`, `make rs-test`, `make py-test`, and `make bench-external-check`.

## Verification

```bash
flow okf validate && make lint-all && make bench-external-check
```

## Acceptance Criteria

- `flow okf validate` reports `0 errors` and `0 warnings`.
- `make lint-all` and `make bench-external-check` pass cleanly, ready for `/flow:finish`.

[^ch04-spec]: repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch04-makefile-docs-and-okf-sync/spec.md
[^okf-bench]: repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
[^okf-http]: repo:.agents/bundles/knowledge/architecture/http/ingress-and-routing.md
