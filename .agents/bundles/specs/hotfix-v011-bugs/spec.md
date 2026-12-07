---
type: Spec
flow_id: hotfix-v011-bugs
title: "Post-Cleanup 0.11 Bug Fixes and Ecosystem Parity Hotfixes"
description: "Fix verified open P0 bugs (#247-#252, #280), DuckDB Vector DDL/distance compilation, QuickJS SSRPool slot reset on unsettled Promises, and remaining sqlspec 0.75.0 adapter correctness gaps."
status: stable
state: in_progress
has_chapters: false
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
plan_revision: 1
plan_commit: 0e518262
state_revision: 2
current_task: null
last_verified_checkpoint: 20fc53d9
last_reviewed_commit: null
created_at: "2026-12-07T12:40:00Z"
updated_at: "2026-12-07T13:06:00Z"
generated: { by: flow/0.36.0, at: "2026-12-07T12:40:00Z" }
verified: []
tags:
  - hotfix
  - postgres
  - framework
  - codegen
  - bundler
  - sqlspec
  - sqlalchemy
sources:
  - id: pg-meta
    resource: src/rs/vertebra-postgres/src/metadata.rs
    title: "Native PostgreSQL parameter OID inference"
  - id: pg-notify
    resource: src/py/vertebra/db/adapters/postgres/notify.py
    title: "PostgreSQL sync and async notification sources"
  - id: spa
    resource: src/py/vertebra/build/spa.py
    title: "Static SPA builder and atomic publish helper"
  - id: lanes
    resource: src/py/vertebra/server/lanes.py
    title: "Multi-lane worker runner and QueueService resolution"
  - id: di-core
    resource: src/py/vertebra/framework/di/_core.py
    title: "DI Provider and key resolution"
  - id: codegen-meta
    resource: src/py/vertebra/build/codegen/_metadata.py
    title: "Route collector and operation ID synthesis"
  - id: params-req
    resource: src/py/vertebra/framework/params/_request.py
    title: "Request parameter validation and body decoding"
  - id: sa-types
    resource: src/py/vertebra/extensions/sqlalchemy/types.py
    title: "SQLAlchemy custom Vector type and distance compilers"
  - id: ssr-rs
    resource: src/rs/vertebra-bundler/src/ssr.rs
    title: "QuickJS SSRPool execution and slot lifecycle"
  - id: spanner-events
    resource: src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py
    title: "Spanner SQLSpec event queue DDL"
---

# Post-Cleanup 0.11 Bug Fixes and Ecosystem Parity Hotfixes (`hotfix-v011-bugs`)

<!-- truth: start -->
- Covers 10 self-contained P0 bug fixes stacked on `feat/cleanup-ch12-tooling-enforcement` (`0e518262`): GitHub issues `#247`, `#248`, `#249`, `#250`, `#251`, `#252`, `#280`, plus `advanced-alchemy 1.13.0b5` DuckDB `Vector` parity, `litestar-vite 0.35.0` QuickJS `SSRPool` reset parity, and `sqlspec 0.75.0` ADK `LIKE`/`ILIKE` escaping and Spanner event options.
- `infer_parameter_oid` returns `0` (unknown) for `PgValue::Text` while warm/described bind format negotiation forces `Format::Text` for `PgValue::Text` so Postgres coerces string inputs to `uuid`, `jsonb`, `enum`, `date`, `timestamptz`, and `inet` [^pg-meta].
- `AsyncPostgresNotificationSource.subscribe()` and `SyncPostgresNotificationSource.subscribe()` establish the dedicated listener and `LISTEN` before returning, reused by `listen()` [^pg-notify].
- `spa._publish()` falls back to copy-and-replace with rollback when `rename()` raises `EXDEV` (or `EBUSY` on mountpoints) [^spa].
- `WorkerRunner.resolve_queue_service()` falls back to DI-registered `QueueService` and `vtb run`/`vtb dev` preflight `--with-workers` before binding TCP [^lanes].
- `Provider(lambda: ..., scope="app")` defers anonymous key rejection until unkeyed registration so mapping-keyed `dependencies=Ellipsis` works [^di-core].
- Trailing-slash MCP/A2A aliases are excluded from schema/codegen and `routes.ts`/`types.d.ts` never emit duplicate keys or empty `.well-known` namespaces [^codegen-meta].
- Validation errors emit Litestar-shaped `extra` entries (`message`, `key`, `source`) with `Validation failed for {method} {path}` detail, and path converter `ValueError` maps to 404 `NotFoundException` [^params-req].
- DuckDB `Vector` compiles to `FLOAT[N]`/`FLOAT[]` with `array_*`/`list_*` distance functions and Alembic reflection parity [^sa-types].
- QuickJS `SSRPool` settles microtask Promises via `Promise::finish()`, detects unsettled Promises (`WouldBlock`), and resets the slot on any render error or pending job [^ssr-rs].
- All 7 remaining SQLSpec ADK memory stores escape `LIKE`/`ILIKE` wildcards with dialect-accurate `ESCAPE` clauses, and Spanner GoogleSQL event queues support `table_options`/`index_options` [^spanner-events].
<!-- truth: end -->

## 1. Specification & Scope

Ten file-disjoint bugfix tasks targeting verified open P0 issues and upstream release correctness gaps.

## 2. Implementation Plan

- [x] [f38f7db8] hotfix-v011-bugs:t01 — Fix Postgres Text OID inference and warm text-format negotiation (#247) (tasks/t01-postgres-text-oid-and-params.md)
- [x] [b1839b91] hotfix-v011-bugs:t02 — Eagerly establish LISTEN in Postgres NotificationSource.subscribe (#248) (tasks/t02-postgres-notify-eager-listen.md)
- [x] [a1cae6ad] hotfix-v011-bugs:t03 — Handle EXDEV/mountpoint fallback with rollback in SPA _publish (#249) (tasks/t03-spa-publish-exdev-fallback.md)
- [x] [87d72b6c] hotfix-v011-bugs:t04 — Resolve DI QueueService and preflight --with-workers before bind (#250) (tasks/t04-with-workers-di-and-preflight.md)
- [x] [9458db0f] hotfix-v011-bugs:t05 — Allow mapping-keyed anonymous lambda Providers in dependencies (#251) (tasks/t05-di-anonymous-lambda-mapping.md)
- [x] [accfbf4a] hotfix-v011-bugs:t06 — Deduplicate trailing-slash MCP/A2A keys in routes.ts and types.d.ts (#252) (tasks/t06-codegen-dedup-routes.md)
- [x] [52031df7] hotfix-v011-bugs:t07 — Align validation error extra shape with Litestar and return 404 on path converter mismatch (#280) (tasks/t07-validation-extra-and-path-404.md)
- [x] [c55c66c7] hotfix-v011-bugs:t08 — Compile DuckDB Vector FLOAT[N]/FLOAT[] DDL, distance functions, and Alembic reflection (tasks/t08-duckdb-vector-ddl-and-distance.md)
- [x] [a31438c8] hotfix-v011-bugs:t09 — Reset QuickJS SSRPool slot on unsettled Promises and runtime errors (tasks/t09-ssr-pool-unsettled-promise-reset.md)
- [x] [20fc53d9] hotfix-v011-bugs:t10 — Escape ADK LIKE/ILIKE wildcards across 7 adapters and add Spanner event table/index options (tasks/t10-sqlspec-adk-like-and-spanner-options.md)

[^pg-meta]: `src/rs/vertebra-postgres/src/metadata.rs` — Native PostgreSQL parameter OID inference.
[^pg-notify]: `src/py/vertebra/db/adapters/postgres/notify.py` — PostgreSQL sync and async notification sources.
[^spa]: `src/py/vertebra/build/spa.py` — Static SPA builder and atomic publish helper.
[^lanes]: `src/py/vertebra/server/lanes.py` — Multi-lane worker runner and QueueService resolution.
[^di-core]: `src/py/vertebra/framework/di/_core.py` — DI Provider and key resolution.
[^codegen-meta]: `src/py/vertebra/build/codegen/_metadata.py` — Route collector and operation ID synthesis.
[^params-req]: `src/py/vertebra/framework/params/_request.py` — Request parameter validation and body decoding.
[^sa-types]: `src/py/vertebra/extensions/sqlalchemy/types.py` — SQLAlchemy custom Vector type and distance compilers.
[^ssr-rs]: `src/rs/vertebra-bundler/src/ssr.rs` — QuickJS SSRPool execution and slot lifecycle.
[^spanner-events]: `src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py` — Spanner SQLSpec event queue DDL.
