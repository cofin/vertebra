---
type: Concept
title: "Planner Notes: ch02 Benchmark Endpoints and Matrix"
description: "Task summary and file inventory for external-benchmarks-suite chapter 2."
status: draft
tags:
  - benchmarks
  - planner-notes
generated:
  by: black-belt/0.3
  at: "2026-12-13T22:25:00Z"
sources:
  - id: ch02-spec
    resource: repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch02-benchmark-endpoints-and-matrix/spec.md
    title: "Chapter 2 specification"
---

# Planner Notes: ch02 Benchmark Endpoints and Matrix

## Files Written

- `chapters/ch02-benchmark-endpoints-and-matrix/spec.md`
- `chapters/ch02-benchmark-endpoints-and-matrix/tasks/t01-native-and-gateway-apps-compliance.md`
- `chapters/ch02-benchmark-endpoints-and-matrix/tasks/t02-scenarios-and-ablation-targets.md`
- `chapters/ch02-benchmark-endpoints-and-matrix/tasks/t03-ch02-apps-and-matrix-tests.md`

## Task Summaries

- `ch02:t01`: Update `data_native.py`, `data_asgi.py`, `data_rsgi.py`, `data_wsgi.py`, and `data_frameworks.py` to serialize `/json` dynamically and add `/plaintext`, `/fortunes`, `/async-db` (`{"items": [...], "count": N}`), and optional `Server` headers.
- `ch02:t02`: Add `fortunes`/`async_db` scenarios, 5 four-worker `Topology.SHM` PostgreSQL ablation targets on ports `8171`–`8175` (including SQLSpec `ProxyAsyncConfig` SHM targets), `PG_ABLATION_TARGETS`, and CLI presets.
- `ch02:t03`: Extend `test_data_apps_native.py`, `test_data_apps_gateways.py`, `test_data_apps_frameworks.py`, `test_matrix_targets_and_scenarios.py`, and `test_cli_matrix_filters.py` for full endpoint, DSN, and matrix validation.

## Root Spec Issues

None

## Open Questions

None
