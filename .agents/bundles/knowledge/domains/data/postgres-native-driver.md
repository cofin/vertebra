---
type: Concept
title: "PostgreSQL Native Extension (vertebra-postgres)"
description: "Standalone free-threaded PyO3 vertebra.db.adapters.postgres._native wheel covering Protocol 3.0 framing, SCRAM-SHA-256-PLUS, Cloud SQL and AlloyDB mTLS/IAM discovery, lossless binary codecs, physical pools, single-Sync pipelines, binary COPY, VTBARROW cursors, notifications, and pgoutput v1 replication sessions."
status: stable
tags:
  - domains
  - database
  - postgres
  - rust
  - arrow
  - replication
generated:
  by: agent:flow-setup
  at: "2026-11-12T23:35:00Z"
verified:
  - by: agent:flow-executor
    at: "2026-12-06T19:35:00Z"
    commit: 5f5ca22b
  - by: agent:bb-executor
    at: "2026-11-21T01:40:00Z"
    commit: 06e99fbf
  - by: agent:flow-learn
    at: "2026-11-14T17:15:00Z"
    commit: 1b191388
  - by: agent:flow-setup
    at: "2026-11-12T23:35:00Z"
    commit: 18baadcd
sources:
  - id: pg-lib-rs
    resource: repo:crates/vertebra-postgres/src/lib.rs
    title: "Standalone gil_used=false vertebra.db.adapters.postgres._native PyO3 module registration"
  - id: pg-pyi
    resource: repo:python/vertebra/db/adapters/postgres/_native.pyi
    title: "Typed PyO3 surface for vertebra.db.adapters.postgres._native"
  - id: pg-protocol-rs
    resource: repo:crates/vertebra-postgres/src/protocol.rs
    title: "Bounded PostgreSQL Wire Protocol 3.0 frame codec and startup negotiation"
  - id: pg-auth-rs
    resource: repo:crates/vertebra-postgres/src/auth.rs
    title: "Cleartext, MD5, SCRAM-SHA-256, and SCRAM-SHA-256-PLUS tls-server-end-point channel binding"
  - id: pg-cloud-mod-rs
    resource: repo:crates/vertebra-postgres/src/cloud/mod.rs
    title: "Cached Cloud SQL Admin v1beta4 and AlloyDB Admin v1alpha ephemeral mTLS material and IAM tokens"
  - id: pg-codecs-mod-rs
    resource: repo:crates/vertebra-postgres/src/codecs/mod.rs
    title: "Lossless scalar, numeric, temporal, interval, JSON/JSONB, array, composite, and pgvector codecs"
  - id: pg-pool-rs
    resource: repo:crates/vertebra-postgres/src/pool.rs
    title: "Physical LIFO connection pool, reset/evict hygiene, and PgBouncer statement-cache gating"
  - id: pg-sync-cursor-rs
    resource: repo:crates/vertebra-postgres/src/cursor.rs::SyncPostgresCursor
    title: "Synchronous DB-API cursor (SyncPostgresCursor) backed by pooled one-shot autocommit and direct sessions"
  - id: pg-async-cursor-rs
    resource: repo:crates/vertebra-postgres/src/cursor.rs::AsyncPostgresCursor
    title: "Asynchronous DB-API cursor (AsyncPostgresCursor) backed by pooled one-shot autocommit and direct sessions"
  - id: pg-pipeline-rs
    resource: repo:crates/vertebra-postgres/src/pipeline.rs
    title: "Single-Sync extended-query pipeline execution, transaction scopes, and out-of-band CancelRequest"
  - id: pg-copy-rs
    resource: repo:crates/vertebra-postgres/src/copy/mod.rs
    title: "Binary COPY IN / COPY OUT streaming codecs and session state machines"
  - id: pg-arrow-rs
    resource: repo:crates/vertebra-postgres/src/arrow/mod.rs
    title: "Native Arrow 60 RecordBatch builders, VTBARROW ShmCapsule cursors, and Arrow COPY import"
  - id: pg-notifications-rs
    resource: repo:crates/vertebra-postgres/src/notifications.rs
    title: "Dedicated AsyncPostgresListener LISTEN/UNLISTEN notification pump"
  - id: pg-pgoutput-rs
    resource: repo:crates/vertebra-postgres/src/replication/pgoutput.rs::PgOutputDecoder
    title: "Incremental pgoutput v1 logical decoding into bounded transaction envelopes"
  - id: pg-feedback-rs
    resource: repo:crates/vertebra-postgres/src/replication/feedback.rs::ReplicationFeedback
    title: "XLogData/keepalive codecs and commit-fenced StandbyStatusUpdate tracking"
  - id: pg-stream-rs
    resource: repo:crates/vertebra-postgres/src/replication/stream.rs::ReplicationSession
    title: "Bounded single-generation CopyBoth replication pump, delivery leases, and deadline shutdown"
  - id: pg-supervisor-rs
    resource: repo:crates/vertebra-postgres/src/replication/supervisor.rs::ReplicationSupervisor
    title: "Generation-fenced ReplicationSupervisor, ReplicationEventDelivery leases, and identity-verified reconnect recovery"
  - id: pg-types-py
    resource: repo:python/vertebra/db/adapters/postgres/types.py
    title: "Python Pg* value wrappers, PgUnchangedToast sentinel, and replication structs"
  - id: pg-driver-py
    resource: repo:python/vertebra/db/adapters/postgres/driver.py
    title: "Public SyncPostgreSQLDriver and AsyncPostgreSQLDriver definitions in driver.py"
  - id: pg-core-py
    resource: repo:python/vertebra/db/adapters/postgres/core.py::PostgreSQLCore
    title: "PostgreSQLCore protocol codecs, query preparation, and validation helpers"
  - id: pg-base-py
    resource: repo:python/vertebra/db/adapters/postgres/driver.py::_PostgresDriverBase
    title: "Shared no-I/O base class for SyncPostgreSQLDriver and AsyncPostgreSQLDriver"
  - id: pg-sync-py
    resource: repo:python/vertebra/db/adapters/postgres/driver.py::SyncPostgreSQLDriver
    title: "Synchronous native PostgreSQL driver over SyncPostgresPool"
  - id: pg-async-py
    resource: repo:python/vertebra/db/adapters/postgres/driver.py::AsyncPostgreSQLDriver
    title: "Asynchronous native PostgreSQL driver over AsyncPostgresPool and AsyncCompletionQueue"
  - id: pg-binds-py
    resource: repo:python/vertebra/db/adapters/postgres/binds.py
    title: "Rust bind-compiler bridge and immutable parameter normalizer"
  - id: pg-dsn-py
    resource: repo:python/vertebra/db/adapters/postgres/_dsn.py::parse_postgres_dsn
    title: "Libpq URI and conninfo DSN parsers (ParsedPostgresDSN, parse_postgres_dsn, parse_libpq_conninfo, parse_query_pairs_strict)"
  - id: pg-options-py
    resource: repo:python/vertebra/db/adapters/postgres/options.py::build_native_client_options
    title: "Staged PostgreSQL option resolution (_resolve_target_options, _resolve_auth_options, _resolve_tls_options, _resolve_pool_options)"
  - id: pg-change-stream-py
    resource: repo:python/vertebra/db/adapters/postgres/change_stream.py
    title: "Durable AsyncPostgresChangeStreamSource with single-flight shielded CAS checkpoints"
  - id: pg-events-py
    resource: repo:python/vertebra/db/adapters/postgres/events.py
    title: "EventSessionRegistry tracking active listeners and replication handles"
---

# PostgreSQL Native Extension (`vertebra-postgres`)

<!-- truth: start -->
- **Standalone Free-Threaded Wheel (`vertebra.db.adapters.postgres._native`)**: `crates/vertebra-postgres` (`#[pymodule(gil_used = false)]`, `vertebra-core[postgres]`) exports 17 classes (`SyncPostgresClient`, `SyncPostgresCursor`, `AsyncPostgresClient`, `AsyncPostgresCursor`, `SyncPostgresPool`, `AsyncPostgresPool`, `SyncPostgresPortal`, `AsyncPostgresPortal`, `SyncPostgresArrowStream`, `AsyncPostgresArrowStream`, `SyncPostgresCopyOut`, `SyncPostgresCopyIn`, `AsyncPostgresCopyOut`, `AsyncPostgresCopyIn`, `AsyncPostgresListener`, `SyncPostgresListener`, `AsyncPostgresReplication`), releasing the GIL on blocking calls and routing cancel-safe futures through `spawn_rust_db_task_with_attr_and_cancel` (query tasks) and `spawn_rust_db_task_with_attr_and_future` (`AsyncPostgresReplication`) over `_vertebra_postgres_completion_drainer` [^pg-lib-rs] [^pg-pyi] [^pg-sync-cursor-rs] [^pg-async-cursor-rs].
- **Wire Protocol 3.0, SCRAM-PLUS & Cloud Dialers**: `protocol.rs` and `auth.rs` implement bounded Protocol `3.0` framing (`14`–`18`), `SSLRequest` + `rustls` (`ring`), Unix domain sockets, cleartext/MD5, and `SCRAM-SHA-256` / `SCRAM-SHA-256-PLUS` (`tls-server-end-point` SHA-256 peer certificate digest); `cloud/` caches ephemeral RSA keys, Cloud SQL `:3307` (`project:instance` SAN/CN) and AlloyDB `:5433` (`MetadataExchangeRequest`) mTLS certificates, and scoped IAM login tokens [^pg-protocol-rs] [^pg-auth-rs] [^pg-cloud-mod-rs].
- **Lossless Binary & Text Codecs**: `codecs/` decodes and encodes booleans, integers, floats, `Decimal` (`NUMERIC` `NaN`/`±Infinity`), `UUID`, `BYTEA`, UTF-8 text/name/XML, `DATE`, `TIME`, `TIMESTAMP`, `TIMESTAMPTZ`, `INTERVAL`, `JSON`/`JSONB` (`0x01` header), multidimensional arrays, session-introspected `pg_type` composites/domains (unknown and range OIDs fall back to text), and `pgvector` (`vector` `f32`, `halfvec` `f16`, `bit`/`varbit`) [^pg-codecs-mod-rs].
- **Pools, Portals, Single-`Sync` Pipelines & Cancellation**: `pool.rs`, `pipeline.rs`, and `portal/` provide LIFO physical pooling with reset-or-evict health checks, PgBouncer `transaction`/`statement` unnamed-statement gating, and bounded portal batch cursors. They also enforce per-command deadlines, out-of-band `CancelRequest` socket retirement, single-`Sync` extended-query pipelines isolated in explicit or implicit savepoint scopes, and mutex poison recovery across session, pool, credentials, pipeline scope, cloud material cache, and replication locks [^pg-pool-rs] [^pg-pipeline-rs].
- **Binary `COPY`, `VTBARROW`, Notifications & `pgoutput` v1 CDC**: `copy/` and `arrow/` drive `PGCOPY` streams and `VTBARROW` `ShmCapsule` cursors; `notifications.rs` pumps `AsyncPostgresListener`; `PgOutputDecoder` (`pgoutput.rs`), `ReplicationFeedback` (`feedback.rs`), `ReplicationSession` (`stream.rs`), and `ReplicationSupervisor` (`supervisor.rs`) supervise identity-verified reconnects (`100ms..=5s`, `MAX_RAW_RECONNECT_ATTEMPTS = 8`) for `AsyncPostgresReplication` [^pg-copy-rs] [^pg-arrow-rs] [^pg-notifications-rs] [^pg-pgoutput-rs] [^pg-feedback-rs] [^pg-stream-rs] [^pg-supervisor-rs] [^pg-types-py].
- **Python Drivers, Base, DSN Parsers, & Durable Change Stream**: `adapters/postgres/driver.py` defines [`SyncPostgreSQLDriver`](../../../../../python/vertebra/db/adapters/postgres/driver.py) and [`AsyncPostgreSQLDriver`](../../../../../python/vertebra/db/adapters/postgres/driver.py) (both inheriting [`_PostgresDriverBase`](../../../../../python/vertebra/db/adapters/postgres/driver.py) with `shield_cleanup` rollback/eviction), paired with `binds.py` (Rust bind-compiler bridge and parameter normalizer), [`_dsn.py`](../../../../../python/vertebra/db/adapters/postgres/_dsn.py) (libpq URI/conninfo parsing), `options.py` (`build_native_client_options` composed of `_resolve_target_options`, `_resolve_auth_options`, `_resolve_tls_options`, and `_resolve_pool_options`), `EventSessionRegistry`, and `AsyncPostgresChangeStreamSource` (single-flight CAS checkpoint before wire ack) [^pg-driver-py] [^pg-base-py] [^pg-binds-py] [^pg-dsn-py] [^pg-options-py] [^pg-change-stream-py] [^pg-events-py].
<!-- truth: end -->

[`crates/vertebra-postgres`](../../../../../crates/vertebra-postgres/src/lib.rs)[^pg-lib-rs], [`db/adapters/postgres/_native.pyi`](../../../../../python/vertebra/db/adapters/postgres/_native.pyi)[^pg-pyi], and [`vertebra.db.adapters.postgres`](../../../../../python/vertebra/db/adapters/postgres/__init__.py) implement Vertebra's pure-Rust PostgreSQL `14`–`18` driver (`postgres-protocol =0.6.12`, wire Protocol `3.0` without `libpq`). Operational boundaries and queue executor requirements live in [PostgreSQL Native Driver Limitations](postgres-limitations.md).

## 1. Transport, Authentication & Cloud Discovery

- **Protocol 3.0 & TLS Channel Binding**: [`protocol.rs`](../../../../../crates/vertebra-postgres/src/protocol.rs)[^pg-protocol-rs] enforces frame length bounds before allocation, negotiates `SSLRequest` (`disable`, `prefer`, `require`, `verify-ca`, `verify-full`) or Unix sockets, and tracks backend `ParameterStatus`, `BackendKeyData` (`process_id`, `secret_key`), and transaction state (`I`/`T`/`E`). [`auth.rs`](../../../../../crates/vertebra-postgres/src/auth.rs)[^pg-auth-rs] binds `SCRAM-SHA-256-PLUS` to the X.509 leaf certificate digest per RFC 5929.
- **Zero-Sidecar Cloud SQL & AlloyDB**: [`cloud/mod.rs`](../../../../../crates/vertebra-postgres/src/cloud/mod.rs)[^pg-cloud-mod-rs] caches ephemeral RSA keypairs, refreshes SQL Admin (`generateEphemeralCert`, `:3307`) and AlloyDB Admin (`generateClientCertificate`, `:5433` `MetadataExchangeRequest`) certificates ahead of expiry, and injects scoped OAuth2 IAM database tokens on direct TCP and mTLS paths.

## 2. Codecs, Extended Query, Pools & Pipelines

| Subsystem | Key Modules & Invariants |
| --- | --- |
| **Type Catalog & Codecs** | [`codecs/mod.rs`](../../../../../crates/vertebra-postgres/src/codecs/mod.rs)[^pg-codecs-mod-rs] and [`types.py`](../../../../../python/vertebra/db/adapters/postgres/types.py)[^pg-types-py] map static built-in OIDs and session-cached dynamic OIDs (`pg_type` / `pg_attribute`) across binary and text formats, preserving exact base-10000 `NUMERIC` scale, `JSONB` `0x01` prefix stripping, `1`-based/custom lower-bound arrays, nested composites, and `pgvector` binary frames. `python_values.rs::extract_pg_value` fast-paths exact built-in Python `date`, `time`, and `datetime` objects via PyO3 C-API getters and returns `PostgresError::Data` for invalid subclass attributes. |
| **Pools, Portals & Deadlines** | [`pool.rs`](../../../../../crates/vertebra-postgres/src/pool.rs)[^pg-pool-rs] and `portal/` manage bounded physical sessions, reset tainted state (`DISCARD ALL` / `ROLLBACK`) or evict broken sockets on release, disable named prepared statements under `PoolerMode::Statement` unconditionally and under `Transaction`/`Auto` unless `protocol_level_pooler_cache` or `advertised_max_prepared` permits them, recover poisoned `Mutex` guards across session, pool, credentials, pipeline scope, cloud material cache, and replication locks, and pair per-command deadlines with out-of-band `CancelRequest` sockets. |
| **Bind Planning & Native Cursors** | `bind_plan.rs` caches placeholder rewriting (`%s`, `%(name)s`, `$N`) and the bind plan per SQL text in the Rust statement cache. [`cursor.rs`](../../../../../crates/vertebra-postgres/src/cursor.rs)[^pg-sync-cursor-rs][^pg-async-cursor-rs] exposes `SyncPostgresCursor` and `AsyncPostgresCursor`, where the pooled one-shot path backs `cursor.execute` in autocommit and pinned sessions back transactions and tenant scopes. |
| **Single-`Sync` Pipelines** | [`pipeline.rs`](../../../../../crates/vertebra-postgres/src/pipeline.rs)[^pg-pipeline-rs] flushes queued `Parse`/`Bind`/`Describe`/`Execute` batches in a single trailing `Sync` message, isolating failures inside ambient transactions or automatic savepoints and retiring desynchronized connections on protocol abort. |

## 3. Binary `COPY`, `VTBARROW`, Notifications & Logical Replication

- **Binary `COPY` & Zero-Copy Arrow**: [`copy/mod.rs`](../../../../../crates/vertebra-postgres/src/copy/mod.rs)[^pg-copy-rs] drives `CopyIn` (`SyncPostgresCopyIn` / `AsyncPostgresCopyIn`) and `CopyOut` (`SyncPostgresCopyOut` / `AsyncPostgresCopyOut`) with explicit `CopyDone`/`CopyFail` fencing and vectored `CopyData` framing (`write_vectored` / `write_all_vectored`). [`arrow/mod.rs`](../../../../../crates/vertebra-postgres/src/arrow/mod.rs)[^pg-arrow-rs] builds `arrow 60` `RecordBatch`es directly from wire rows into `ShmArrowStreamWriter` (`VTBARROW` `ShmCapsule` -> `ArrowCursor`), accepts Arrow C Data Interface (`__arrow_c_stream__`, `__arrow_c_array__`, `PyCapsule`) and IPC buffers directly, validates per-batch logical footprint with `record_batch_logical_memory_size`, and streams rows through pre-resolved columnar encoders and stack-allocated base-10000 `Decimal128`/`Decimal256` encoders into binary `COPY FROM STDIN`.
- **Notifications, `pgoutput` v1 Replication & Durable `AsyncPostgresChangeStreamSource`**: [`notifications.rs`](../../../../../crates/vertebra-postgres/src/notifications.rs)[^pg-notifications-rs] runs a dedicated non-pooled `AsyncPostgresListener` socket pump. [`pgoutput.rs`](../../../../../crates/vertebra-postgres/src/replication/pgoutput.rs)[^pg-pgoutput-rs], [`feedback.rs`](../../../../../crates/vertebra-postgres/src/replication/feedback.rs)[^pg-feedback-rs], [`stream.rs`](../../../../../crates/vertebra-postgres/src/replication/stream.rs)[^pg-stream-rs], and [`supervisor.rs`](../../../../../crates/vertebra-postgres/src/replication/supervisor.rs)[^pg-supervisor-rs] decode streaming v1 WAL changes incrementally (`PgUnchangedToast`, raw non-UTF-8 `bytea`), gate `StandbyStatusUpdate` on published `Commit` end LSNs, supervise verified reconnects, and feed [`AsyncPostgresChangeStreamSource`](../../../../../python/vertebra/db/adapters/postgres/change_stream.py)[^pg-change-stream-py] (`PostgresCheckpointStore` / `MemoryPostgresCheckpointStore` CAS persistence before `acknowledge(lsn)`, with `EventSessionRegistry`[^pg-events-py] closing active handles on driver shutdown).

## 4. Python Driver Layer (`driver.py`, `binds.py`, `types.py`, `_dsn.py`, `options.py`)

- **Shared Base, Sync & Async Drivers ([`driver.py`](../../../../../python/vertebra/db/adapters/postgres/driver.py)[^pg-base-py][^pg-sync-py][^pg-async-py])**: [`_PostgresDriverBase`](../../../../../python/vertebra/db/adapters/postgres/driver.py) (`__slots__ = ()`) holds shared no-I/O configuration, codecs, state bookkeeping, and direct async event helpers inherited first by `SyncPostgreSQLDriver` and `AsyncPostgreSQLDriver`. [`driver.py`](../../../../../python/vertebra/db/adapters/postgres/driver.py)[^pg-driver-py] defines both drivers over native `vertebra.db.adapters.postgres._native` (`SyncPostgresPool` / `AsyncPostgresPool`), with [`core.py`](../../../../../python/vertebra/db/adapters/postgres/core.py)[^pg-core-py] providing `PostgreSQLCore` native JSONB/`PGCOPY` codec bindings (`encode_jsonb` and `decode_pgcopy_rows` call `vertebra._vertebra` directly; `encode_pgcopy_rows` retains Python encoding only for non-zero `flags` or header extension bytes), query preparation, validation helpers, shielded rollback/eviction (`shield_cleanup`), `SyncPostgresPipeline` / `AsyncPostgresPipeline`, `VTBARROW` `ArrowCursor` + `load_from_arrow`, and `ChangeFeed` hooks.
- **Bind Bridge, Value Types, DSN Parsers & Staged Options ([`binds.py`](../../../../../python/vertebra/db/adapters/postgres/binds.py)[^pg-binds-py], [`types.py`](../../../../../python/vertebra/db/adapters/postgres/types.py)[^pg-types-py], [`_dsn.py`](../../../../../python/vertebra/db/adapters/postgres/_dsn.py)[^pg-dsn-py], [`options.py`](../../../../../python/vertebra/db/adapters/postgres/options.py)[^pg-options-py])**: `compile_postgres_binds` delegates placeholder scanning and parameter ordering to Rust (`vertebra.db.adapters.postgres._native.compile_binds`) and normalizes parameters into owned immutable values; `python_values.rs` encodes Python `bool`, `int`, `float`, `list` (including `[]`), `tuple`, and `dict` directly as JSON when targeting `JSON_OID`/`JSONB_OID`, while `PgJSON` accepts tuples and registers with SQLSpec's declared JSON coercer and inline `::json`/`::jsonb` cast coercion; [`types.py`](../../../../../python/vertebra/db/adapters/postgres/types.py)[^pg-types-py] defines the `Pg*` parameter wrappers, `PgUnchangedToast`, replication structs, and `_project_public_row` for pipeline results; [`_dsn.py`](../../../../../python/vertebra/db/adapters/postgres/_dsn.py)[^pg-dsn-py] holds `ParsedPostgresDSN`, `parse_postgres_dsn`, `parse_libpq_conninfo`, and `parse_query_pairs_strict` (percent-decoded Unix sockets preserving `+`, multi-host failover lists, re-exported by `options.py`); and `options.py::build_native_client_options` runs four named per-concern steps (`_resolve_target_options`, `_resolve_auth_options`, `_resolve_tls_options`, and `_resolve_pool_options`) using `vertebra.db.driver._common::normalize_tls_profile`, `pooler_mode` / `pgbouncer`, and `PGUSER`/`PGDATABASE`/`PGPASSWORD`/`PGHOST`/`PGPORT` precedence.

[^pg-lib-rs]: `crates/vertebra-postgres/src/lib.rs` — Standalone `gil_used=false` `vertebra.db.adapters.postgres._native` PyO3 module registration.
[^pg-pyi]: `python/vertebra/db/adapters/postgres/_native.pyi` — Typed PyO3 surface for `vertebra.db.adapters.postgres._native`.
[^pg-protocol-rs]: `crates/vertebra-postgres/src/protocol.rs` — Bounded PostgreSQL Wire Protocol 3.0 frame codec and startup negotiation.
[^pg-auth-rs]: `crates/vertebra-postgres/src/auth.rs` — Cleartext, MD5, SCRAM-SHA-256, and SCRAM-SHA-256-PLUS channel binding.
[^pg-cloud-mod-rs]: `crates/vertebra-postgres/src/cloud/mod.rs` — Cached Cloud SQL and AlloyDB ephemeral mTLS material and IAM tokens.
[^pg-codecs-mod-rs]: `crates/vertebra-postgres/src/codecs/mod.rs` — Lossless scalar, numeric, temporal, JSON/JSONB, array, composite, and pgvector codecs.
[^pg-pool-rs]: `crates/vertebra-postgres/src/pool.rs` — Physical LIFO connection pool, reset/evict hygiene, and PgBouncer statement-cache gating.
[^pg-sync-cursor-rs]: `crates/vertebra-postgres/src/cursor.rs::SyncPostgresCursor` — Synchronous DB-API cursor backed by pooled one-shot autocommit and direct sessions.
[^pg-async-cursor-rs]: `crates/vertebra-postgres/src/cursor.rs::AsyncPostgresCursor` — Asynchronous DB-API cursor backed by pooled one-shot autocommit and direct sessions.
[^pg-pipeline-rs]: `crates/vertebra-postgres/src/pipeline.rs` — Single-`Sync` extended-query pipeline execution, transaction scopes, and cancellation.
[^pg-copy-rs]: `crates/vertebra-postgres/src/copy/mod.rs` — Binary `COPY IN` / `COPY OUT` streaming codecs and session state machines.
[^pg-arrow-rs]: `crates/vertebra-postgres/src/arrow/mod.rs` — Native Arrow 60 `RecordBatch` builders, `VTBARROW` `ShmCapsule` cursors, and Arrow `COPY` import.
[^pg-notifications-rs]: `crates/vertebra-postgres/src/notifications.rs` — Dedicated `AsyncPostgresListener` `LISTEN`/`UNLISTEN` notification pump.
[^pg-pgoutput-rs]: `crates/vertebra-postgres/src/replication/pgoutput.rs::PgOutputDecoder` — Incremental `pgoutput` v1 logical decoding into bounded transaction envelopes.
[^pg-feedback-rs]: `crates/vertebra-postgres/src/replication/feedback.rs::ReplicationFeedback` — `XLogData`/keepalive codecs and commit-fenced `StandbyStatusUpdate` tracking.
[^pg-stream-rs]: `crates/vertebra-postgres/src/replication/stream.rs::ReplicationSession` — Bounded single-generation `CopyBoth` replication pump, delivery leases, and deadline shutdown.
[^pg-supervisor-rs]: `crates/vertebra-postgres/src/replication/supervisor.rs::ReplicationSupervisor` — Generation-fenced `ReplicationSupervisor`, `ReplicationEventDelivery` leases, and identity-verified reconnect recovery.
[^pg-types-py]: `python/vertebra/db/adapters/postgres/types.py` — Python `Pg*` value wrappers, `PgUnchangedToast` sentinel, and replication structs.
[^pg-driver-py]: `python/vertebra/db/adapters/postgres/driver.py` — Public `SyncPostgreSQLDriver` and `AsyncPostgreSQLDriver` definitions.
[^pg-core-py]: `python/vertebra/db/adapters/postgres/core.py::PostgreSQLCore` — `PostgreSQLCore` protocol codecs, query preparation, and validation helpers.
[^pg-base-py]: `python/vertebra/db/adapters/postgres/driver.py::_PostgresDriverBase` — Shared no-I/O base class for `SyncPostgreSQLDriver` and `AsyncPostgreSQLDriver`.
[^pg-sync-py]: `python/vertebra/db/adapters/postgres/driver.py::SyncPostgreSQLDriver` — Synchronous native PostgreSQL driver over `SyncPostgresPool`.
[^pg-async-py]: `python/vertebra/db/adapters/postgres/driver.py::AsyncPostgreSQLDriver` — Asynchronous native PostgreSQL driver over `AsyncPostgresPool` and `AsyncCompletionQueue`.
[^pg-binds-py]: `python/vertebra/db/adapters/postgres/binds.py` — Rust bind-compiler bridge and immutable parameter normalizer.
[^pg-dsn-py]: `python/vertebra/db/adapters/postgres/_dsn.py::parse_postgres_dsn` — Libpq URI and conninfo DSN parsers (`ParsedPostgresDSN`, `parse_postgres_dsn`, `parse_libpq_conninfo`, `parse_query_pairs_strict`).
[^pg-options-py]: `python/vertebra/db/adapters/postgres/options.py::build_native_client_options` — Staged PostgreSQL option resolution (`_resolve_target_options`, `_resolve_auth_options`, `_resolve_tls_options`, `_resolve_pool_options`).
[^pg-change-stream-py]: `python/vertebra/db/adapters/postgres/change_stream.py` — Durable `AsyncPostgresChangeStreamSource` with single-flight shielded CAS checkpoints.
[^pg-events-py]: `python/vertebra/db/adapters/postgres/events.py` — `EventSessionRegistry` tracking active listeners and replication handles.
