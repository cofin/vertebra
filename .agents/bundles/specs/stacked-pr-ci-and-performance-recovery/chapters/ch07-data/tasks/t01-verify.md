---
title: "Database, SQLSpec, queues and storage"
description: "Implement and verify Database, SQLSpec, queues and storage"
status: stable
type: Task
id: "ch07:t01"
chapter_id: ch07-data
state: in_progress
priority: P0
worksheet_format: compact
verification_strategy: integration_acceptance
depends_on: []
files: [src/py/vertebra, src/rs/vertebra-sqlite]
---

# Database, SQLSpec, queues and storage

- Restore SQLite cancellation isolation and RESP tracking-cache consistency.
- Preserve SQLSpec Arrow statement parameters on cache hits.
- Restore mathematically symmetric cosine similarity.
- Correct partial heartbeat renewal handling and timezone-independent scheduler initialization.
- Profile PostgreSQL encoding, SQLite, DuckDB, Arrow conversion, SQLSpec statement caching, Redis, Valkey and queue operations.
- Benchmark storage memory and local backends against their saved reports.
- Exercise successful, concurrent, cancelled and fallback operations to ensure optimized paths retain their contracts.

Acceptance requires Preserve existing improvements in storage, DuckDB and SQLSpec. Recover every confirmed slower adapter workload without weakening isolation or cleanup.


## Verification

Run `uv run --no-sync pytest -q src/py/tests/unit/framework/test_queue_worker_and_scheduler.py` and verify each acceptance condition against the approved release gates.

## Evidence and remaining checks

`fb5ae6fd1` · The isolated SQLite release passes 267 tests and stubtest. Storage passes 936 tests. Verify SQLSpec, RESP CPU time, tracking invalidation and storage tails with matching release artifacts.

## Open issues at handoff

Live Valkey sync CPU time including warmup rises about 18% for GET/SET, 16% for pipeline and 21% for PubSub. Redis async PubSub throughput falls 5.7% and median latency rises 7.9%. Repeat on an idle host while retaining invalidation guarantees. DuckDB P99 and async SQLite results vary with load. Repeat with the final native first-row projection and storage changes. SQLite still buffers all native rows. Memory reads still copy bytes on the event loop.
