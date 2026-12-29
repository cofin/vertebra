---
type: Spec
flow_id: hot-path-debloat
parent_flow: hot-path-debloat
chapter_id: ch01-tasks-and-queues
title: "Requests in tasks, correct queues, green CI"
description: "Fix #681 CI failures and small verified defects, run every async request inside native _RequestTask, unify streaming middleware ownership via PendingStream, add CAS payload replacement and stats across queue stores, and fix Litestar StoreQueueBackend (#682) and framework queue bugs."
status: stable
state: completed
planning_status: complete
planning_quality: standard
depends_on_chapters: []
replan_trigger: null
plan_revision: 1
plan_commit: 6c2bf6a
state_revision: 2
current_task: null
last_reviewed_commit: "167052ec0"
generated:
  by: agent:antigravity
  at: "2026-12-28T15:15:00Z"
created_at: "2026-12-28T15:15:00Z"
tags:
  - runtime
  - queues
  - correctness
sources:
  - id: asgi-batch
    resource: repo:src/rs/vertebra-py/src/asgi/batch.rs::drive_asgi_batch
    title: "Native, ASGI, and RSGI coroutine batch drivers"
  - id: litestar-queues
    resource: repo:src/py/vertebra/extensions/litestar/queues/backend.py::StoreQueueBackend
    title: "Litestar store-backed queue backend"
  - id: sql-queue
    resource: repo:src/py/vertebra/db/driver/sql_queue.py::BaseAsyncSqlQueueStore
    title: "Shared SQL queue store base"
---

# Requests in tasks, correct queues, green CI

<!-- truth: start -->
- Fixes `#681` (Python 3.14 `\z` glob suffix and retry jitter check) and small verified defects across MCP, Starlette, worker crash window, docs, proxy-sensitive tests, and weak assertions (`t01`).
- Replaces `SteppedCoroutine` with native `_RequestTask` / `RequestTaskScope` so every async request runs inside a current task from step 1, fixing FastAPI `@app.middleware("http")` and Starlette `BaseHTTPMiddleware` 500s (`t02`).[^asgi-batch]
- Unifies streaming response ownership under middleware into `PendingStream` and collapses response coercion (`t03`).
- Adds `SyncQueuePayloadCapable` / `AsyncQueuePayloadCapable` (`replace_payload`), `get_statistics`, ready-only `expire_overdue`, and Spanner/Oracle/SQLite fixes across all queue stores (`t04`).[^sql-queue]
- Fixes `#682` in `StoreQueueBackend` (remove `_cleared_execution_refs`, derived lease, unified recovery, missing execution-ref methods, uncapped stats/cancel, single heartbeat renewal), `WorkerRunner.reap_stale()`, and `SharedQueueBackend` duplicate enqueue (`t05`).[^litestar-queues]
<!-- truth: end -->

## 1. Specification, Context & Provenance

Chapter 1 delivers all correctness fixes on `feat/hot-path-debloat` before performance and module consolidation PRs land.[^asgi-batch][^litestar-queues][^sql-queue]

## 2. Requirements, Concrete Contracts & Architecture

- **R1 (`t01`)**: Fix `#681` and small verified defects across `storage/_common.py`, `agent/mcp/{stdio,routes,experimental/__init__}.py`, `extensions/starlette/plugin.py`, `vertebra-http/src/workers/factory.rs`, docs, `conftest.py`, and three weak tests.
- **R2 (`t02`)**: Implement `RequestTask` / `RequestTaskScope` in `src/rs/vertebra-py/src/asgi/request_task.rs`, delete `stepped.rs`, update batch drivers, loops, runner, lifecycle, and remove task-promotion workarounds.
- **R3 (`t03`)**: Add `PendingStream` in `server/dispatch/batch.py`, migrate route/flattened/nested middleware callers, remove `_ROUTE_MW_SPECIAL` / `_ROUTE_MW_BG_TASKS`, and unify response coercion in `server/responses/coercion.py`.
- **R4 (`t04`)**: Add `SyncQueuePayloadCapable` / `AsyncQueuePayloadCapable` (`replace_payload`) and `get_statistics` across SQL, SQLite, Oracle, Spanner, MongoDB, and RESP stores; keep `expire_overdue` ready-only; fix Spanner `max_retries`, Oracle reap, and SQLite `reserve_identity`.
- **R5 (`t05`)**: Fix `StoreQueueBackend` (`#682`), move shared record mutators to `_records.py`, fix `framework/queues/runner.py` reaping and `SharedQueueBackend` duplicate idempotency handling.
- **R6 (`t06`)**: Update changelog, docs, and OKF knowledge chapters; run full Chapter 1 verification.

### Alternatives Considered

| Interface Shape | Depth | Locality | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| Native `_RequestTask` with `RequestTaskScope` + `replace_payload` protocol | High: solves FastAPI middleware 500s and cross-process queue ref clearing without schema migration | High: Rust task in one module, SQL CAS in base store | Low: thin dialect overrides only where SQL differs | Chosen |
| Force `asyncio.create_task` on every request + add `execution_ref` DB column | Low: regresses non-suspending throughput and breaks existing queue table schemas | Low: requires schema migrations across 9 engines | High: every engine DDL and migration | Rejected |

## 3. Documentation & OKF Knowledge Plan

- Update `docs/changelog/index.md`, `docs/reference/database-capabilities.md`, `docs/usage/queues-and-realtime.md`, `docs/usage/routing-and-handlers.md`, `docs/getting-started/installation.md`, `docs/usage/native-webview.md`, `README.md`, `src/rs/vertebra-http/README.md`, and affected OKF knowledge files.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Verification |
| --- | --- | --- |
| R1 | `hot-path-debloat:ch01:t01` | Targeted unit tests + Python 3.14 glob test + Rust `workers::factory` test |
| R2 | `hot-path-debloat:ch01:t02` | `make dev`, `test_ffi.py`, `test_worker.py`, `test_vertebra_server.py` (FastAPI/Starlette middleware on embedded + shm) |
| R3 | `hot-path-debloat:ch01:t03` | `test_dispatch.py`, `test_mount_pipeline.py` rebuilt/replaced/failing stream cases |
| R4 | `hot-path-debloat:ch01:t04` | `test_sql_queue_base.py`, per-engine queue tests, `db-conformance` |
| R5 | `hot-path-debloat:ch01:t05` | `extensions/litestar/test_queues.py`, `test_queue_backends_shm_memory.py`, `test_queue_worker_and_scheduler.py` |
| R6 | `hot-path-debloat:ch01:t06` | `make dev && make lint-all && make test && make coverage && make rs-coverage && make docs && bb okf validate --strict --include-specs` |

## 5. Implementation Plan

- [x] [167052e] ch01:t01 — Fix #681 CI failures and small verified defects (tasks/t01-ci-green-and-small-defects.md)
- [x] [167052e] ch01:t02 — Implement native _RequestTask and remove task workarounds (tasks/t02-native-request-task.md)
- [x] [167052e] ch01:t03 — Unify streaming middleware ownership via PendingStream (tasks/t03-pending-stream-middleware.md)
- [x] [167052e] ch01:t04 — Add queue store replace_payload, get_statistics, and correctness fixes (tasks/t04-queue-stores-cas-and-fixes.md)
- [x] [167052e] ch01:t05 — Fix Litestar StoreQueueBackend (#682) and framework queue bugs (tasks/t05-litestar-store-backend-and-queues.md)
- [x] [167052e] ch01:t06 — Update docs, knowledge, changelog, and verify Chapter 1 (tasks/t06-ch01-docs-knowledge-and-verify.md)

## 6. Current State & Remaining Plan Snapshot

- Chapter 1 complete on branch `feat/hot-path-debloat` (`167052ec0`, PR [#683](https://github.com/cofin/vertebra/pull/683)).
