---
title: "Database, SQLSpec, queues and storage"
description: "Implement and verify Database, SQLSpec, queues and storage"
status: stable
type: Spec
parent_flow: stacked-pr-ci-and-performance-recovery
chapter_id: ch07-data
state: in_progress
planning_status: complete
depends_on_chapters: []
current_task: "ch07:t01"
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

## Tasks

- [x] [fb5ae6f] [ch07:t02](tasks/t02-implementation.md) Project one SQLite dictionary and streamline memory storage
- [~] [ch07:t01](tasks/t01-verify.md) Verify chapter acceptance and resolve open findings
