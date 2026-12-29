---
type: Spec
kind: Spec
flow_id: hot-path-debloat
title: "Faster requests, correct queues, and a smaller codebase"
description: "Run async requests inside a native request task, fix queue recovery and CI failures (#681, #682), speed up database and cache hot paths, consolidate Python/Rust/TS modules, and shrink and speed up the test suite."
status: stable
state: active
has_chapters: true
chapters:
  - ch01-tasks-and-queues
  - ch02-hot-paths
  - ch03-python-modules
  - ch04-rust-ts-tools-ci
  - ch05-test-consolidation
current_chapter: ch05-test-consolidation
current_task: hot-path-debloat:ch05:t01
planning_quality: standard
plan_revision: 1
plan_commit: 6c2bf6a
state_revision: 4
last_reviewed_commit: "aec9e51be"
generated:
  by: agent:antigravity
  at: "2026-12-28T15:15:00Z"
created_at: "2026-12-28T15:15:00Z"
tags:
  - runtime
  - queues
  - performance
  - consolidation
sources:
  - id: asgi-batch
    resource: repo:src/rs/vertebra-py/src/asgi/batch.rs::drive_asgi_batch
    title: "Native, ASGI, and RSGI coroutine batch drivers"
  - id: py-async
    resource: repo:src/rs/vertebra-core/src/py_async.rs::TaskAwaitable
    title: "Rust async completion bridge"
  - id: litestar-queues
    resource: repo:src/py/vertebra/extensions/litestar/queues/backend.py::StoreQueueBackend
    title: "Litestar store-backed queue backend"
  - id: sql-queue
    resource: repo:src/py/vertebra/db/driver/sql_queue.py::BaseAsyncSqlQueueStore
    title: "Shared SQL queue store base"
  - id: adr-012
    resource: repo:.agents/bundles/knowledge/decisions/adr-012-custom-event-loop-decision.md
    title: "ADR-012: Keep External Asyncio Event Loops"
---

# Faster requests, correct queues, and a smaller codebase

<!-- truth: start -->
- Five-chapter specification delivered as sequential pull requests, one per chapter, preserving documented public APIs, package `__all__`, `vtb` CLI flags, `VERTEBRA_*` env vars, wheel boundaries, and TypeScript `exports`.[^asgi-batch][^py-async][^litestar-queues][^sql-queue][^adr-012]
- Approved public surface register rows: `SyncQueuePayloadCapable` / `AsyncQueuePayloadCapable` (`replace_payload`), `get_statistics` on every queue store, `vertebra.agent.mcp.experimental` lazy exports, ready-only `expire_overdue`, Spanner `max_retries` enforcement, SQLite `reserve_identity` retry exhaustion `RuntimeError`, `SharedQueueBackend` duplicate idempotency return, Starlette `vite_config` wiring, and native `_RequestTask` (`asyncio.current_task()` always set on async requests).
- Replaces remaining deferred work in `native-completion-bridge` and `native-async-runtime` (closed in `ch02-hot-paths` alongside ADR-012 amendment).
<!-- truth: end -->

## 1. Specification, Context & Provenance

Stepping request coroutines outside an asyncio task causes FastAPI `@app.middleware("http")` and Starlette `BaseHTTPMiddleware` to fail with HTTP 500 (`anyio NoEventLoopError`) on every request, and breaks `asyncio.timeout`, `TaskGroup`, and `anyio.fail_after` before the first suspension.[^asgi-batch]
In queues, `StoreQueueBackend` hardcodes 30-second leases against 30-33 second default heartbeats, clears `execution_ref` in a leaking process-local dict, and skips heartbeats on unlimited stale sweeps ([#682](https://github.com/cofin/vertebra/issues/682)).[^litestar-queues]
On `main`, Python 3.14 glob translation (`\z`) and a one-sided jitter assertion fail canary CI ([#681](https://github.com/cofin/vertebra/issues/681)).
Profiling confirms external event loops remain 1-10% of worker CPU (ADR-012 stays), while per-request `asyncio.Task` + `Future` allocation and Tokio `spawn_blocking` wakeups dominate SQLite and Redis worker CPU.[^py-async][^adr-012]

## 2. Requirements, Concrete Contracts & Architecture

- **R1 (Chapter 1: Requests in tasks, correct queues, green CI)**: Fix `#681`, replace `SteppedCoroutine` with native `_RequestTask` (`RequestTaskScope`), unify streaming middleware ownership (`PendingStream`), add `replace_payload` and `get_statistics` across all queue stores with Spanner/Oracle/SQLite/expiry fixes, fix `StoreQueueBackend` (`#682`) and framework queue runner/shm bugs, and resolve small verified defects.
- **R2 (Chapter 2: Faster database and cache routes)**: Evolve `TaskAwaitable` to hold its own result and resume `_RequestTask` directly without creating `asyncio.Future`, add `vertebra-core/src/blocking_lane.rs` for SQLite/DuckDB/Oracle with per-op atomic cancel flags, fix row-decoding and HTTP hot-path allocations, freeze startup heap via `gc.collect(); gc.freeze()`, switch benchmark apps to `schema_type`/`fetch_json_bytes`, amend ADR-012, and close `native-completion-bridge` and `native-async-runtime`.
- **R3 (Chapter 3: Fewer Python modules)**: Remove 125 internal Python modules without import shims (keeping every documented name and package `__all__`), lift duplicated SQLSpec/SQL queue/driver/security/agent/codegen logic, and update test/knowledge imports.
- **R4 (Chapter 4: Less duplicate Rust, TypeScript, tools, and CI)**: Generate Sync/Async driver PyO3 methods via macros, consolidate `vertebra-db` wire/error/TLS helpers and runtime crate duplicates, shrink TS client and benchmark/release tooling, and fix `test-rust` and `3.14t` CI build times.
- **R5 (Chapter 5: Smaller, faster tests)**: Consolidate ~82 redundant test files into engine-table contract suites, remove meta/scaffolding tests, replace slow local servers/sleeps with fakes/events, and enforce per-area coverage plus fault injection before deleting old files.

### Alternatives Considered

| Interface Shape | Depth | Locality | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| Native `_RequestTask` + Future-free `TaskAwaitable` + shared `blocking_lane` | High: keeps asyncio compatibility while removing Task/Future/spawn_blocking overhead | High: localized in `vertebra-py/src/asgi/request_task.rs` and `vertebra-core` | Low: all 16 wheels inherit `py_async.rs` | Chosen |
| Custom Rust asyncio event loop | Low: at most 1-10% worker CPU gain with full multi-platform asyncio surface | Low: forks event-loop stack | High: separate package and platform poller | Rejected |
| Cross-wheel `CompletionRingCapsule` | Low: bridge is 8% of worker CPU | Medium: requires matching C-ABI layout across wheels | High: 16 wheel ABI coupling | Rejected |

## 3. Documentation & OKF Knowledge Plan

- Update `docs/changelog/index.md` under `## Unreleased`, affected user docs (`docs/usage/databases.md`, `docs/usage/queues-and-realtime.md`, `docs/reference/database-capabilities.md`, `docs/usage/routing-and-handlers.md`, `docs/getting-started/installation.md`, `docs/usage/native-webview.md`, `README.md`), and affected OKF knowledge chapters in each chapter's PR.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Chapter | Verification |
| --- | --- | --- |
| R1 | `ch01-tasks-and-queues` | `make dev && make lint-all && make test && make coverage && make rs-coverage` + queue engine conformance + Python 3.14 glob tests |
| R2 | `ch02-hot-paths` | Interleaved SQLite/Redis/PG benchmarks vs `main` on 3.12, 3.14, free-threaded + `make rs-bench` + `make check` |
| R3 | `ch03-python-modules` | Public API snapshot diff (only approved additions) + wheel checks + `make bench-micro` + `make check` |
| R4 | `ch04-rust-ts-tools-ci` | All 17 stubtest checks + wheel checks + TS bundle check + CI timing comparison |
| R5 | `ch05-test-consolidation` | Per-area coverage parity + fault injection + unit CPU < 500s |

## 5. Implementation Plan

- [x] [167052e] ch01-tasks-and-queues — Requests in tasks, correct queues, and green CI (chapters/ch01-tasks-and-queues/spec.md)
- [x] [d2afd79] ch02-hot-paths — Faster database and cache routes (chapters/ch02-hot-paths/spec.md)
- [x] [8c6a526] ch03-python-modules — Fewer Python modules (chapters/ch03-python-modules/spec.md)
- [x] [aec9e51] ch04-rust-ts-tools-ci — Less duplicate Rust, TypeScript, tools, and CI (chapters/ch04-rust-ts-tools-ci/spec.md)
- [ ] ch05-test-consolidation — Smaller, faster tests (chapters/ch05-test-consolidation/spec.md)

## 6. Current State & Remaining Plan Snapshot

- Chapters `ch01-tasks-and-queues`, `ch02-hot-paths`, `ch03-python-modules`, and `ch04-rust-ts-tools-ci` are complete and stacked on `feat/hot-path-debloat`, `feat/hot-path-debloat-ch02`, `feat/hot-path-debloat-ch03`, and `feat/hot-path-debloat-ch04`.
- Remaining chapter: `ch05-test-consolidation`.
