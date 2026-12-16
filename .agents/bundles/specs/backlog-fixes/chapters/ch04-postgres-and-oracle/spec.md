---
type: Spec
parent_flow: backlog-fixes
chapter_id: ch04-postgres-and-oracle
title: "Postgres and Oracle Backlog Fixes"
description: "Resolve 10 PostgreSQL and Oracle backlog issues (#453-#462) across native drivers, replication, Arrow/COPY, cancellation, SEPS wallets, sessionless transactions, and SQLSpec adapters in one stacked PR."
status: draft
state: completed
planning_status: complete
depends_on_chapters: []
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
parent_prd: null
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
last_reviewed_commit: cfd95a95f
created_at: "2026-12-15T22:25:00Z"
tags:
  - postgres
  - oracle
  - drivers
  - sqlspec
  - replication
  - seps
sources:
  - id: pg-driver
    resource: repo:src/py/vertebra/db/adapters/postgres/driver.py::SyncPostgreSQLDriver.execute_many
    title: "PostgreSQL sync/async driver execute_many, cursor, and cancel seams"
  - id: pg-cursor-rs
    resource: repo:src/rs/vertebra-postgres/src/cursor.rs::SyncPostgresCursor.executemany
    title: "PostgreSQL native cursor executemany and single-call dispatch"
  - id: pg-repl-rs
    resource: repo:src/rs/vertebra-postgres/src/replication/mod.rs::PostgresReplicationConnection
    title: "PostgreSQL logical replication connection and py_bridge"
  - id: pg-arrow-rs
    resource: repo:src/rs/vertebra-postgres/src/arrow/schema.rs::PostgresArrowSchema
    title: "PostgreSQL Arrow schema, builder, and COPY import plan"
  - id: pg-pool-rs
    resource: repo:src/rs/vertebra-postgres/src/pool.rs::PostgresPool.query_oneshot
    title: "PostgreSQL physical pool, clean return detection, and reset"
  - id: pg-notify-py
    resource: repo:src/py/vertebra/db/adapters/postgres/notify.py::AsyncPostgresNotificationSource.subscribe
    title: "PostgreSQL LISTEN/NOTIFY subscription lifecycle"
  - id: gcp-cache-rs
    resource: repo:src/rs/vertebra-core/src/gcp_auth/cache.rs::GcpTokenCache
    title: "GCP token cache freshness and monotonic clock checks"
  - id: sqlspec-pg-typing
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/postgres/_typing.py::PostgresSyncConnectionContext
    title: "SQLSpec PostgreSQL connection reset context"
  - id: ora-worker-rs
    resource: repo:src/rs/vertebra-oracle/src/client/worker.rs::OracleWorkerHandle
    title: "Oracle worker thread, out-binds, reset, and break handle"
  - id: ora-seps-rs
    resource: repo:src/rs/vertebra-oracle/src/seps.rs::SepsCredentialStore
    title: "Oracle SEPS PKCS#12 and SSO wallet parser"
  - id: ora-driver-py
    resource: repo:src/py/vertebra/db/adapters/oracle/driver.py::SyncOracleDriver
    title: "Oracle sync/async Python drivers and pooled sessions"
  - id: sqlspec-ora-events
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py::OracleSyncEventsBackend
    title: "SQLSpec Oracle AQ and table event backend ack/nack"
---

# Chapter 4: Postgres and Oracle

<!-- truth: start -->
- Resolves all 10 PostgreSQL and Oracle backlog issues (`#453`–`#462`) across 12 worksheets (`ch04:t01`–`ch04:t12`) targeting one stacked PR.
- Issues `#457` and `#461` split into two tasks each (`t05`/`t06` and `t10`/`t11`) so every task stays at or below ~220 LOC and keeps ready tasks on separate files.
- Shared `ch04` files (`cursor.rs`, `driver.py`, `_postgres.pyi`, `pool.rs`, `worker.rs`, `cursor/reply.rs`, `oracle/driver.py`, `test_oracle.py`) are serialized via `depends_on` edges (`t01 -> {t02, t04, t05}`, `t04 -> t06`, `t08 -> t10 -> t11 -> t12`).
- Native Rust edits rebuild `vertebra-postgres`, `vertebra-oracle`, and `vertebra-py` via `make dev-ext` / `make dev` before Python tests and `stubtest`.
- Shared OKF limitation chapters (`.agents/bundles/knowledge/domains/data/postgres-limitations.md`, `database-driver-limitations.md`, `extensions/sqlspec-limitations.md`) are updated in `ch12-packaging-and-docs` (`#529`).
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Scope & Verified Baseline

This chapter covers all 10 PostgreSQL and Oracle issues in `backlog-fixes` (`#453`–`#462`). Direct inspection of the live repository established the current gaps:

- `SyncPostgreSQLDriver.execute_many` and `AsyncPostgreSQLDriver.execute_many` pop and discard `timeout` and `parameter_oids`, while native `SyncPostgresCursor.executemany` and `AsyncPostgresCursor.executemany` accept neither keyword (`#453`)[^pg-driver][^pg-cursor-rs].
- `PostgresReplicationConnection` and `AsyncPostgresReplication` validate pre-existing `pg_replication_slots` and publications but expose no create/drop `replication_slot` or publication helpers (`#454`)[^pg-repl-rs].
- `vertebra-postgres` Arrow export/import (`schema.rs`, `builder.rs`, `import/plan.rs`) rejects several documented PostgreSQL scalar and array/interval/bit/numeric edge cases across Arrow C Data and binary `COPY` round-trips (`#455`)[^pg-arrow-rs].
- `spawn_single_call_prepared` passes `cancel_session = None` for `CursorSource::Pool` and `PostgresPool::query_oneshot` retires physical sockets on cancel/timeout instead of draining to `ReadyForQuery` (while explicit `SessionHandle` checkouts preserve cancel-sent retirement) (`#456`)[^pg-cursor-rs][^pg-pool-rs].
- `notify.py::subscribe()` returns early without waiting for readiness when `_listening` is true and `_listener` is absent/closed; `PostgresDriver.cursor()` bypasses checkout leases; `is_clean_oneshot_query` misses session-mutating statements (`SET`, `LISTEN`, `PREPARE`, multi-statement `;`); `GcpTokenCache` and `credentials.rs` check expiry solely against wall-clock `SystemTime::now()` (`#457`)[^pg-notify-py][^pg-driver][^pg-pool-rs][^gcp-cache-rs].
- `PostgresSyncConnectionContext` and `PostgresAsyncConnectionContext` hardcode `"RESET ALL"` in `_reset_conn()` with no `DISCARD ALL` or disabled option (`#458`)[^sqlspec-pg-typing].
- Oracle `worker.rs`, `pool.rs`, and `driver.py` skip `ecid` on the underlying connection, flush session attributes mid-callback, drop `out_binds` on query/returning methods, skip rollback on pooled `close()`, and leave `OracleBreakHandle` armed across `WorkerCommand::Close` or `check_cancelled()` races (`#459`)[^ora-worker-rs][^ora-driver-py].
- `seps.rs` explicitly rejects legacy 3DES PKCS#12 PBE schemes (`ewallet.p12` / `cwallet.sso`) (`#460`)[^ora-seps-rs].
- `vertebra._oracle` and `SyncOracleDriver` / `AsyncOracleDriver` lack native `begin_sessionless_transaction`, `resume_sessionless_transaction`, `suspend_sessionless_transaction`, `set_transaction_priority`, and `suspend_on_success` cursor/client hooks already expected by SQLSpec `OracleSyncDriver` / `OracleAsyncDriver` (`#461`)[^ora-worker-rs][^ora-driver-py].
- `OracleSyncEventsBackend.nack` and `OracleAsyncEventsBackend.nack` append to an in-process `_buffers` deque instead of rolling back or requeuing via transactional Oracle AQ semantics, while `ack()` is a no-op when `_source` is attached (`#462`)[^sqlspec-ora-events].

### 1.2 Chapter Dependencies

`ch04-postgres-and-oracle` is an independent root (`depends_on_chapters: []`). Downstream chapters `ch07-redis-valkey-cloud-tls-driver-api` (`#486`, `#538`, `#539`) and `ch09-sqlspec-sqlalchemy-host-extensions` (`#500`–`#503`) depend on `ch04`.

## 2. Requirements, Concrete Contracts & Architecture

### Requirements

- **`R4.1` (`#453`, `ch04:t01`)**: Thread `parameter_oids` and `timeout` through `SyncPostgresCursor.executemany`, `AsyncPostgresCursor.executemany`, `SyncPostgreSQLDriver.execute_many`, `AsyncPostgreSQLDriver.execute_many`, and `_postgres.pyi`[^pg-cursor-rs][^pg-driver].
- **`R4.2` (`#454`, `ch04:t02`)**: Expose validated `create_replication_slot`, `drop_replication_slot`, `create_publication`, and `drop_publication` helpers with `if_not_exists`, `if_exists`, and `temporary` support on `PostgresReplicationConnection` and `AsyncPostgresReplication`[^pg-repl-rs].
- **`R4.3` (`#455`, `ch04:t03`)**: Complete Arrow and binary `COPY` conversions in `vertebra-postgres` (`schema.rs`, `builder.rs`, `import/plan.rs`) preserving precision, timezone metadata, and nullability across round-trips[^pg-arrow-rs].
- **`R4.4` (`#456`, `ch04:t04`)**: Wire out-of-band `CancelRequest` for pooled single-call queries (`CursorSource::Pool` / `PostgresPool::query_oneshot`) and return connections to the idle pool after clean `ReadyForQuery` drain without retiring healthy sockets[^pg-cursor-rs][^pg-pool-rs].
- **`R4.5` (`#457`, `ch04:t05`, `ch04:t06`)**: Await listener readiness in `notify.py::subscribe()`, enforce checkout leases on unpinned pooled `cursor()` paths, tighten `is_clean_oneshot_query` / reset detection in `pool.rs`, and guard `GcpTokenCache` / Postgres IAM freshness with monotonic `Instant` clocks[^pg-notify-py][^pg-driver][^pg-pool-rs][^gcp-cache-rs].
- **`R4.6` (`#458`, `ch04:t07`)**: Add `session_reset_statement` (`"RESET ALL"`, `"DISCARD ALL"`, or `None`) to `PostgresDriverFeatures` and `PostgresSyncConfig`/`PostgresAsyncConfig`, honoring it in `PostgresSyncConnectionContext` and `PostgresAsyncConnectionContext`[^sqlspec-pg-typing].
- **`R4.7` (`#459`, `ch04:t08`)**: Flush `ecid` and session attributes deterministically before `session_callback` and queries, surface `out_binds` on returning/query helpers when requested, roll back uncommitted work on pool release/close, and disarm `OracleBreakHandle` across all command/cancel paths[^ora-worker-rs][^ora-driver-py].
- **`R4.8` (`#460`, `ch04:t09`)**: Support 3DES-encrypted PKCS#12 PBE schemes (`pbeWithSHAAnd3-KeyTripleDES-CBC` and `pbeWithSHAAnd2-KeyTripleDES-CBC`) via PKCS#12 KDF (`id = 1, 2`) in `vertebra-oracle/src/seps.rs`[^ora-seps-rs].
- **`R4.9` (`#461`, `ch04:t10`, `ch04:t11`)**: Implement `begin_sessionless_transaction`, `resume_sessionless_transaction`, `suspend_sessionless_transaction`, `set_transaction_priority`, and `suspend_on_success` across `vertebra._oracle` workers/clients/cursors, `_oracle.pyi`, and `SyncOracleDriver`/`AsyncOracleDriver`[^ora-worker-rs][^ora-driver-py].
- **`R4.10` (`#462`, `ch04:t12`)**: Wire transactional Oracle AQ/table `ack()` and `nack()` in `OracleSyncEventsBackend` and `OracleAsyncEventsBackend` to commit/roll back or requeue via AQ visibility rather than in-memory `_buffers`[^sqlspec-ora-events].

### Non-Goals

- Do not update `.agents/bundles/knowledge/**` limitation files, `AGENTS.md`, or `CHANGELOG.md` in `ch04`; `ch12-packaging-and-docs` (`#529`) updates shared docs after all code chapters land.
- Do not add standalone `test_*remediation*.py` or `test_*audit*.py` files; extend canonical files under `src/py/tests/unit/db/adapters/{postgres,oracle}/`, `src/py/tests/unit/extensions/sqlspec/adapters/`, and `src/rs/` `#[cfg(test)]` / integration suites.
- Do not require a live Oracle 26ai, Cloud SQL, or Docker PostgreSQL daemon in unit suites; verify protocol/wire/FFI behavior using loopback harnesses, test wallets, and driver doubles.

### Failure Modes & Invariants

- **Pooled socket leaks on cancel (`#456`)**: If `CancelRequest` times out or the backend fails to return `ReadyForQuery` within `reset_timeout`, the pool lease must retire rather than re-enter the idle queue corrupted.
- **Stubtest divergence (`#453`, `#454`, `#461`)**: Any PyO3 signature change in `vertebra-postgres` or `vertebra-oracle` must update `src/py/vertebra/_postgres.pyi` or `src/py/vertebra/_oracle.pyi` in the same chapter so `make stubtest` stays green.
- **Clock skew token expiry (`#457`)**: Monotonic `Instant` tracking in `GcpTokenCache` must handle backward wall-clock jumps (`SystemTime::now()` moving earlier) without treating expired tokens as fresh, and handle forward jumps without masking real expiration.
- **3DES PKCS#12 cipher downgrade (`#460`)**: Adding 3DES decryption for legacy `ewallet.p12`/`cwallet.sso` must preserve `MacData` HMAC verification and cumulative KDF work budgets.

### Alternatives Considered

| Decision | Selected Shape | Alternatives Rejected | Trade-Off (Depth, Locality, Adapter Count) |
| --- | --- | --- | --- |
| Pooled Postgres cancel & reuse (`#456`) | Thread `PostgresCancelHandle` into `PostgresPool::query_oneshot` and `spawn_single_call_prepared` and reuse socket only on clean `ReadyForQuery` drain | (B) Always retire socket on cancel; (C) Cancel only on `SessionHandle` and ignore pool one-shots | **Depth:** high (`1` cancel-drain invariant in `pool.rs`/`cursor.rs`); **Locality:** 3 Rust files; **Adapters:** `0` wrapper classes. |
| Oracle sessionless & priority (`#461`) | Implement `WorkerCommand` variants + `DBMS_TRANSACTION` / `ALTER SESSION SET TXN_PRIORITY` + `suspend_on_success` in `vertebra-oracle` and expose on Python drivers | (B) Pure-Python SQL strings only in `sqlspec/adapters/oracle/driver.py`; (C) Upgrade `oracledb` crate past `26.0.0-beta.6` | **Depth:** high (SQLSpec's existing `_execute_accepts_suspend_on_success` probe works automatically); **Locality:** isolated to `vertebra-oracle` + `oracle/driver.py`; **Adapters:** `0` SQLSpec-only shims. |
| Monotonic token freshness (`#457`) | Keep `GcpTokenSnapshot` unchanged and store monotonic `Instant` expiry on an internal cache entry wrapper in `vertebra-core/src/gcp_auth/cache.rs` and on `ScopedLoginSnapshot` in `vertebra-postgres/src/credentials.rs` | (B) Add a public `acquired_monotonic: Instant` field to `GcpTokenSnapshot` (forces edits across `source.rs` and `capsule.rs`); (C) Patch wall-clock check only inside `vertebra-postgres/src/credentials.rs` | **Depth:** high (protects all Google Cloud callers without breaking `GcpTokenSnapshot` struct literals); **Locality:** 2 Rust modules (`gcp_auth/cache.rs`, `postgres/credentials.rs`); **Adapters:** `0`. |

## 3. Documentation & OKF Knowledge Plan

Checklist status: `[0/3 deferred to ch12]`

| Target | Planned Update | Owning Chapter |
| --- | --- | --- |
| `.agents/bundles/knowledge/domains/data/postgres-limitations.md` | Remove resolved `#453`–`#458` caveats (`execute_many`, replication DDL, pooled cancel, LISTEN readiness, `DISCARD ALL`) | `ch12-packaging-and-docs` |
| `.agents/bundles/knowledge/domains/data/database-driver-limitations.md` | Document Oracle 3DES SEPS wallet support (`#460`) and session/cancel/out-bind fixes (`#459`) | `ch12-packaging-and-docs` |
| `.agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md` | Update Oracle 26ai sessionless support (`#461`), Postgres `DISCARD ALL` (`#458`), and Oracle AQ `ack`/`nack` (`#462`) | `ch12-packaging-and-docs` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Issue | Task ID | Primary Files | Primary Verification |
| --- | --- | --- | --- | --- |
| `R4.1` `execute_many` `timeout` & `parameter_oids` | `#453` | `ch04:t01` | `vertebra-postgres/src/cursor.rs`, `postgres/driver.py`, `_postgres.pyi` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_cursor.py -q --tb=short` |
| `R4.2` Replication `slot` & publication DDL | `#454` | `ch04:t02` | `vertebra-postgres/src/replication/{mod,py_bridge}.rs`, `_postgres.pyi` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_replication.py -q --tb=short` |
| `R4.3` Arrow & PGCOPY conversion gaps | `#455` | `ch04:t03` | `vertebra-postgres/src/arrow/{schema,builder,import/plan}.rs` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_copy.py src/py/tests/unit/db/adapters/postgres/test_arrow_streams.py -q --tb=short` |
| `R4.4` Pooled query cancel without retire | `#456` | `ch04:t04` | `vertebra-postgres/src/{cursor,pool,session/connection_query}.rs` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_cancel.py -q --tb=short` |
| `R4.5` LISTEN readiness & cursor leases | `#457` | `ch04:t05` | `postgres/{notify,driver}.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_notify.py src/py/tests/unit/db/adapters/postgres/test_driver.py -q --tb=short` |
| `R4.5` Reset detection & monotonic token clock | `#457` | `ch04:t06` | `vertebra-postgres/src/{pool,credentials}.rs`, `vertebra-core/src/gcp_auth/cache.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --test it gcp_auth && uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_pools.py -q --tb=short` |
| `R4.6` SQLSpec Postgres `DISCARD ALL` reset | `#458` | `ch04:t07` | `sqlspec/adapters/postgres/{_typing,config}.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py -q --tb=short` |
| `R4.7` Oracle session, out-binds, rollback, cancel | `#459` | `ch04:t08` | `vertebra-oracle/src/{client/worker,pool}.rs`, `oracle/driver.py` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/oracle/test_driver.py -q --tb=short` |
| `R4.8` Oracle 3DES PKCS#12 SEPS wallets | `#460` | `ch04:t09` | `vertebra-oracle/{Cargo.toml,src/seps.rs}` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-oracle seps && uv run --no-sync pytest src/py/tests/unit/db/adapters/oracle/test_config.py -q --tb=short` |
| `R4.9` Oracle sessionless & priority native | `#461` | `ch04:t10` | `vertebra-oracle/src/client/{worker,py}.rs`, `notify.rs`, `lib.rs`, `cursor/{callable,reply}.rs`, `oracle/driver.py` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-oracle && uv run --no-sync pytest src/py/tests/unit/db/adapters/oracle/test_driver.py -q --tb=short` |
| `R4.9` Oracle sessionless cursor & stubs | `#461` | `ch04:t11` | `vertebra-oracle/src/cursor/{sync,asynch,mod,reply}.rs`, `_oracle.pyi` | `uv run --no-sync pytest src/py/tests/unit/db/adapters/oracle/test_cursor.py src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py -q --tb=short` |
| `R4.10` SQLSpec Oracle AQ `ack()` / `nack()` | `#462` | `ch04:t12` | `sqlspec/adapters/oracle/events.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py -q --tb=short` |

## 5. Implementation Plan

- [x] [15243f6] `ch04:t01` — Forward `timeout` and `parameter_oids` through Postgres `execute_many` (`#453`, `tasks/t01-postgres-execute-many-timeout-oids.md`)
- [x] [15243f6] `ch04:t02` — Create and drop Postgres logical `replication_slot` and publication DDL (`#454`, `tasks/t02-postgres-replication-slot-publication-ddl.md`)
- [x] [15243f6] `ch04:t03` — Close Postgres Arrow and PGCOPY conversion gaps (`#455`, `tasks/t03-postgres-arrow-pgcopy-gaps.md`)
- [x] [15243f6] `ch04:t04` — Wire query cancellation for pooled Postgres queries without retiring sockets (`#456`, `tasks/t04-postgres-pooled-cancel-keep-socket.md`)
- [x] [15243f6] `ch04:t05` — Fix Postgres LISTEN readiness signaling and pooled cursor leases (`#457`, `tasks/t05-postgres-listen-readiness-cursor-leases.md`)
- [x] [15243f6] `ch04:t06` — Tighten Postgres pool reset detection and use monotonic Google Cloud token cache clock (`#457`, `tasks/t06-postgres-reset-detection-token-clock.md`)
- [x] [15243f6] `ch04:t07` — Add `DISCARD ALL` session reset option for SQLSpec Postgres pools (`#458`, `tasks/t07-sqlspec-postgres-discard-all-reset.md`)
- [x] [15243f6] `ch04:t08` — Fix Oracle session ordering, out-binds, release rollback, and cancel flag (`#459`, `tasks/t08-oracle-session-outbinds-rollback-cancel.md`)
- [x] [15243f6] `ch04:t09` — Support 3DES PKCS#12 wallets in Oracle SEPS credential loading (`#460`, `tasks/t09-oracle-seps-3des-pkcs12.md`)
- [x] [15243f6] `ch04:t10` — Add native Oracle sessionless transaction and `TXN_PRIORITY` worker/driver hooks (`#461`, `tasks/t10-oracle-sessionless-priority-native.md`)
- [x] [15243f6] `ch04:t11` — Wire `suspend_on_success` on Oracle native cursors and update `_oracle.pyi` stubs (`#461`, `tasks/t11-oracle-sessionless-cursor-stubs.md`)
- [x] [15243f6] `ch04:t12` — Implement transactional Oracle AQ `ack()` and `nack()` in SQLSpec events (`#462`, `tasks/t12-sqlspec-oracle-aq-ack-nack.md`)

### Chapter Verification Command

```bash
make dev-ext EXT=postgres && make dev-ext EXT=oracle && make postgres-test && make oracle-test && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

Chapter `ch04-postgres-and-oracle` is fully specified (`planning_status: complete`, 12 tasks `ch04:t01`–`ch04:t12`, `state: planned`). Ready entry tasks are `t01`, `t03`, `t07`, `t08`, and `t09`; dependent tasks (`t02`, `t04`, `t05`, `t06`, `t10`, `t11`, `t12`) serialize shared files cleanly.
