---
type: Concept
title: "Planner Notes: ch01 HTTP Ingress and PostgreSQL Drivers"
description: "Task summary and file inventory for external-benchmarks-suite chapter 1."
status: draft
tags:
  - benchmarks
  - planner-notes
generated:
  by: black-belt/0.3
  at: "2026-12-13T22:25:00Z"
sources:
  - id: ch01-spec
    resource: repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch01-http-ingress-and-pg-drivers/spec.md
    title: "Chapter 1 specification"
---

# Planner Notes: ch01 HTTP Ingress and PostgreSQL Drivers

## Files Written

- `chapters/ch01-http-ingress-and-pg-drivers/spec.md`
- `chapters/ch01-http-ingress-and-pg-drivers/tasks/t01-http-server-header-and-pipeline-flush.md`
- `chapters/ch01-http-ingress-and-pg-drivers/tasks/t02-fortune-items-seed-and-backend.md`
- `chapters/ch01-http-ingress-and-pg-drivers/tasks/t03-postgres-drivers-native-asyncpg-psycopg.md`
- `chapters/ch01-http-ingress-and-pg-drivers/tasks/t05-sqlspec-shm-proxy-and-orm-drivers.md`
- `chapters/ch01-http-ingress-and-pg-drivers/tasks/t04-ch01-driver-backend-unit-tests.md`

## Task Summaries

- `ch01:t01`: Add opt-in `ServerConfig.server_header` (`VERTEBRA_SERVER_HEADER`) via `dispatch_request` `apply_server_header` and `h1_pipeline_flush` (`VERTEBRA_H1_PIPELINE_FLUSH`) in `vertebra-http` with unit tests.
- `ch01:t02`: Add `HelloMessage`, `FortuneRow`, `AsyncDbRating`, 9-column `AsyncDbItem`, `AsyncDbResponse`, `encode_json_hello()`, `render_fortunes_html()`, `VALID_DB_ADAPTER_FLAVORS` extensions, `strip_shm_broker_dsn()`, 12/200-row `fortune` and `items` seeders, and `DataBackend` + `WorldDriver` updates.
- `ch01:t03`: Update `pyproject.toml`/`uv.lock` (`psycopg[binary,pool]`), implement `AsyncpgWorldDriver` and `PsycopgAsyncWorldDriver` with DSN sanitization, plus `fetch_fortunes_*` and `query_items_*` across Postgres and SQLite drivers.
- `ch01:t05`: Extend `SQLSpecWorldDriver` with `upstream_asyncpg` and `upstream_psycopg` wrapped in `ProxyAsyncConfig` / `ProxySyncConfig` SHM leases and implement ORM `fortune`/`items` parity.
- `ch01:t04`: Add offline unit tests in `test_external_bench_drivers.py` validating SQL/ORM/SQLSpec proxy parity, DSN sanitization, XSS escaping, and adapter routing.

## Root Spec Issues

None

## Open Questions

None
