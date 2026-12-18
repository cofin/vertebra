---
type: Spec
flow_id: backlog-large-features
kind: Spec
parent_prd: null
title: "Backlog Large Features Stacked PR Suite"
description: "Implement 23 open large-feature issues (#396-#398, #400-#419) as a 7-PR stacked sequence built atop backlog-fixes, covering native bundler import resolution, WASI 0.2 linking, Windows SHM transport, TTL-aware SHM cache eviction, opt-in pgoutput v2, adapter-owned change streams, per-lease pinned broker transactions, self-contained SQLAlchemy dialects, Django backends, SQLSpec adapters, and opt-in live cloud and multi-engine tests."
status: implemented
state: active
has_chapters: true
chapters:
  - ch01-bundler-and-wasi
  - ch02-shm-and-windows-ipc
  - ch03-broker-and-change-streams
  - ch04-sqlalchemy-dialects
  - ch05-django-backends
  - ch06-sqlspec-adapters
  - ch07-live-cloud-and-db-tests
current_chapter: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
last_reviewed_commit: 7d76117f3
created_at: "2026-12-16T01:04:14Z"
tags:
  - backlog
  - bundler
  - wasm
  - shm
  - replication
  - sqlalchemy
  - django
  - sqlspec
sources:
  - id: workflow
    resource: "repo:.agents/bundles/knowledge/workflow.md"
    title: "Project Workflow, Verification Commands, and Polyglot Rules"
  - id: backlog-fixes-spec
    resource: "repo:.agents/bundles/specs/backlog-fixes/spec.md"
    title: "Upstream stacked PR specification whose changes this suite builds atop"
  - id: rust-bundler
    resource: "repo:src/rs/vertebra-bundler/src/bundler.rs::Bundler"
    title: "Single-entry Oxc bundler and build entrypoint"
  - id: bundler-config
    resource: "repo:src/rs/vertebra-bundler/src/config.rs::BundleConfig"
    title: "Native bundler configuration and output validation"
  - id: wasm-host
    resource: "repo:src/py/vertebra/wasm/__init__.py::WASMPluginHost"
    title: "Capability-scoped WASI plugin host and sandbox policy enforcement"
  - id: core-shm
    resource: "repo:src/rs/vertebra-core/src/shm.rs::ShmRegion"
    title: "Cross-platform shared-memory region mapping and ownership header"
  - id: core-attach
    resource: "repo:src/rs/vertebra-core/src/broker_attach.rs::AttachError"
    title: "Authenticated broker attachment handshake and platform guard"
  - id: core-cache
    resource: "repo:src/rs/vertebra-core/src/broker/cache/mod.rs::SharedCache"
    title: "Shared-memory cache table and overflow ring arena"
  - id: pg-pgoutput
    resource: "repo:src/rs/vertebra-postgres/src/replication/pgoutput.rs::PgOutputDecoder"
    title: "PostgreSQL pgoutput logical replication decoder"
  - id: db-capabilities
    resource: "repo:src/py/vertebra/db/driver/capabilities.py::AsyncChangeSource"
    title: "Synchronous and asynchronous change-source capability protocols"
  - id: db-capsule
    resource: "repo:src/rs/vertebra-db/src/broker_capsule.rs::BrokerPoolBackend"
    title: "Cross-cdylib BrokerPoolBackend and BrokerEngineCapsule vtable"
  - id: broker-host
    resource: "repo:src/py/vertebra/extensions/broker/host.py::BrokerHost"
    title: "Broker host worker-exit recovery and DBRPC rollback dispatch"
  - id: sa-dialects
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/dialects/__init__.py::register_sqlalchemy_dialects"
    title: "SQLAlchemy +vtb and +vertebra dialect registry"
  - id: django-backends
    resource: "repo:src/py/vertebra/extensions/django/db/backends/__init__.py::DatabaseWrapperMixin"
    title: "Shared Django DatabaseWrapperMixin over vertebra.db.dbapi"
  - id: sqlspec-adapters
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/__init__.py"
    title: "Lazy SQLSpec adapter export surface"
  - id: server-pyproject
    resource: "repo:src/rs/vertebra-http/pyproject.toml"
    title: "vertebra-server Maturin exclusion rules preserving core wheel boundaries"
  - id: google-embedder
    resource: "repo:src/py/vertebra/embeddings/_google.py::VertexEmbedder"
    title: "Vertex AI REST and Gemini gRPC cloud embedders"
  - id: conformance-gate
    resource: "repo:src/py/tests/integration/conformance_gate.py::ConformanceGate"
    title: "Environment-gated multi-engine conformance selector and zero-skip check"
---

# Backlog Large Features Stacked PR Suite

<!-- truth: start -->
- Implements 23 open large-feature issues (`#396`–`#398`, `#400`–`#419`) across 7 stacked chapter PRs (`ch01`–`ch07`), built atop `backlog-fixes` (`#436`–`#549`, `#552`) with zero re-planned `backlog-fixes` tasks [^backlog-fixes-spec].
- Issue map per chapter: `ch01` (`#397`, `#398`), `ch02` (`#418`, `#419`), `ch03` (`#400`, `#416`, `#417`), `ch04` (`#401`, `#403`, `#405`, `#408`, `#410`, `#412`), `ch05` (`#402`, `#404`, `#406`, `#407`), `ch06` (`#409`, `#411`, `#413`, `#414`), and `ch07` (`#396`, `#415`).
- Chapter ordering enforces `ch02 -> ch03` on `src/py/tests/unit/extensions/broker/test_shm_broker.py` and SHM broker transport contracts, `ch04 -> ch06` on `src/rs/vertebra-http/pyproject.toml`, and `ch01..ch06 -> ch07` before final opt-in tests and OKF docs; `ch01`, `ch02`, `ch04`, and `ch05` remain independent roots.
- Dialects (`ch04`), Django backends (`ch05`), and SQLSpec adapters (`ch06`) are self-contained over `vertebra.db.dbapi` and `vertebra.db.adapters.*`, with zero cross-adapter shared helper modules or compatibility shims [^sa-dialects] [^django-backends] [^sqlspec-adapters].
- `ch04` and `ch05` eliminate `duckdb-engine`, `sqlalchemy-bigquery`, `sqlalchemy-spanner`, and `django-google-spanner`, while `ch04` and `ch06` preserve the `#552` `vertebra-core` vs `vertebra-server` boundary in `src/rs/vertebra-http/pyproject.toml` [^backlog-fixes-spec] [^server-pyproject].
- Paths requiring live cloud projects or vendor services (`#396`, `#415`, and cloud-only dialect or backend paths) receive opt-in tests behind environment variables, link with `Refs` instead of `Closes`, and record unverified paths in OKF limitations during `ch07`.
- Each task is `<= 300` LOC with separate `files:` and `tests:` in canonical test modules, omits `from __future__ import annotations` and inline `#` comments in Python, and runs quiet checks [^workflow].
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Stacked Baseline

`cofin/vertebra` tracks 23 open large-feature issues (`#396`–`#398`, `#400`–`#419`). They cover native bundling, WASI 0.2 components, Windows shared-memory IPC, TTL-aware SHM cache eviction, opt-in `pgoutput` v2 streaming, adapter-owned change streams, and per-lease pinned broker transactions. They also cover self-contained SQLAlchemy dialects, Django backends, SQLSpec adapters, and opt-in live cloud and multi-engine tests.

This specification plans against the tree as it stands after `backlog-fixes` lands [^backlog-fixes-spec]:

- PostgreSQL replication slot/publication DDL (`#454`), pool/cursor/cancel fixes (`#453`, `#455`–`#458`), and cross-engine driver, DB-API, `pipeline()`, and DataFusion fixes (`#464`–`#487`, `#538`–`#542`) are owned by `backlog-fixes` `ch04`–`ch07` and are not re-planned here.
- Db2 and Sybase capsule registration (`#495`), configurable partition and segment limits (`#496`), multi-URL routing (`#499`), DBRPC hardening (`#549`), and SHM cache invalidation ring wiring (`#497`) are owned by `backlog-fixes` `ch08`.
- Framework-free `vertebra.extensions.sqlalchemy` (excluding `store.py`) and `vertebra.extensions.sqlspec` (excluding `native.py` and `store.py`) alongside `[project.entry-points."sqlalchemy.dialects"]` live in `vertebra-core` (`pyproject.toml`) after `backlog-fixes` `ch12` (`#552`). New dialects (`ch04`) and SQLSpec adapters (`ch06`) must keep zero upward imports into `framework`, `server`, or host frameworks.
- Shared OKF limitation chapters are brought current by `backlog-fixes` `ch12` (`#529`); `ch07` of this suite extends them with the new capabilities and every unverified live-cloud or vendor path from `ch01`–`ch07`.

### 1.2 Chapter Planning & Verification Baseline

- Chapter planners read each assigned GitHub issue and inspect live post-`backlog-fixes` source seams before writing chapter `spec.md` and `tasks/*.md` files.
- Each task owns separate `files:` and `tests:` sets within canonical test directories (`src/py/tests/`, `src/rs/` crate tests), sized at `<= 300` LOC per worker run, with zero `test_*remediation*.py` or `test_*audit*.py` files.
- Python modules omit `from __future__ import annotations`, use PEP 585/604/695 annotations and Google docstrings with zero inline `#` comments, and declare quiet checks (`uv run --no-sync ruff check ...`, `uv run --no-sync mypy ...`, `uv run --no-sync pytest ... -q --tb=short`) [^workflow].
- Rust crate edits rebuild touched PyO3 extensions via `make dev-ext EXT=<name>` or `make dev` before running `pytest` or `make stubtest` [^workflow].

### 1.3 Subsystem Seam Summary

| Chapter | Primary Subsystem Seams | Canonical Test & Verification Targets |
| --- | --- | --- |
| `ch01-bundler-and-wasi` | `src/rs/vertebra-bundler/src/{bundler,config}.rs` [^rust-bundler] [^bundler-config], `src/py/vertebra/build/_orchestrator.py`, `src/py/vertebra/_bundler.pyi`, `src/py/vertebra/wasm/__init__.py` [^wasm-host] | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-bundler`, `src/py/tests/unit/build/`, `src/py/tests/unit/wasm/test_wasm.py` |
| `ch02-shm-and-windows-ipc` | `src/rs/vertebra-core/src/{shm,broker_attach,cleanup}.rs` [^core-shm] [^core-attach], `src/rs/vertebra-core/src/broker/{mod.rs,cache/*}` [^core-cache], `src/rs/vertebra-core/src/platform/windows.rs` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core`, `src/py/tests/unit/cache/`, `src/py/tests/unit/extensions/broker/` |
| `ch03-broker-and-change-streams` | `src/rs/vertebra-postgres/src/replication/{pgoutput,preflight,mod,stream,supervisor,py_bridge}.rs` [^pg-pgoutput], `src/py/vertebra/db/driver/capabilities.py` [^db-capabilities], `src/py/vertebra/db/adapters/{postgres,mongodb,mssql,oracle,mysql}/change_stream.py`, `src/rs/vertebra-{mysql,mssql,oracle,duckdb,sqlite,db2,sybase}/` (`BrokerPoolBackend` [^db-capsule]), `src/py/vertebra/extensions/broker/host.py` [^broker-host] | `make postgres-test`, `make {mysql,mssql,oracle,duckdb,sqlite,db2,sybase}-test`, `src/py/tests/unit/db/`, `src/py/tests/unit/extensions/broker/test_shm_broker.py`, `src/py/tests/integration/extensions/test_multiprocess_pool_sharing.py` |
| `ch04-sqlalchemy-dialects` | `src/py/vertebra/extensions/sqlalchemy/dialects/{duckdb,bigquery,spanner,db2,sybase,databricks,__init__}.py` [^sa-dialects], `pyproject.toml`, `src/rs/vertebra-http/pyproject.toml` [^server-pyproject], `src/py/tests/unit/test_import_boundaries.py` | `src/py/tests/unit/extensions/sqlalchemy/`, `src/py/tests/unit/build/packaging/test_extension_wheels.py`, `src/py/tests/unit/test_import_boundaries.py` |
| `ch05-django-backends` | `src/py/vertebra/extensions/django/db/backends/{duckdb,bigquery,spanner,mssql}/`, `src/py/vertebra/extensions/django/db/backends/__init__.py` [^django-backends] | `src/py/tests/unit/extensions/django/` |
| `ch06-sqlspec-adapters` | `src/py/vertebra/extensions/sqlspec/adapters/{db2,sybase,databricks,datafusion}/`, `src/py/vertebra/extensions/sqlspec/adapters/__init__.py` [^sqlspec-adapters], `src/py/vertebra/extensions/sqlspec/__init__.py`, `src/rs/vertebra-http/pyproject.toml` [^server-pyproject] | `src/py/tests/unit/extensions/sqlspec/adapters/`, `src/py/tests/unit/extensions/test_import_boundaries.py`, `src/py/tests/unit/test_import_boundaries.py`, `src/py/tests/unit/build/packaging/test_extension_wheels.py`, `make core-wheel-check`, `make server-wheel-check` |
| `ch07-live-cloud-and-db-tests` | `src/py/tests/integration/conformance_gate.py` [^conformance-gate], `src/py/tests/integration/{conftest.py,embeddings/,db/}`, `src/py/vertebra/embeddings/_google.py` [^google-embedder], `Makefile`, `.github/workflows/ci-full.yml`, `.agents/bundles/knowledge/**` | `src/py/tests/unit/db/test_conformance_gate.py`, env-gated `src/py/tests/integration/` suites, `bb validate --okf --strict --json` |

## 2. Requirements, Concrete Contracts & Architecture

### Requirements (`R1`..`R7`)

- **`R1` (`ch01-bundler-and-wasi`, issues `#397`, `#398`)**:
  - **Native Bundler Import Resolution (`#397`)**: Extend `Bundler` and `BundleConfig` (`src/rs/vertebra-bundler/src/{bundler,config}.rs`) [^rust-bundler] [^bundler-config], `_bundler.pyi`, and `BuildOrchestrator`. Native builds must resolve relative, TS path-alias, and `node_modules` ESM/CJS import graphs, emit chunk outputs and source maps, and write content-hashed asset manifests without requiring Vite.
  - **WASI 0.2 Linking (`#398`)**: Extend `WASMPluginHost` (`src/py/vertebra/wasm/__init__.py`) [^wasm-host] to link WASI 0.2 Component Model guests (`wasmtime.component`, `wasi:cli`, `wasi:http`) alongside `wasi_snapshot_preview1` modules. Preserve `WASMSandboxPolicy` fail-closed capability checks (`allow_network`, `allowed_preopen_dirs`, `env_vars`, `max_fuel`, `max_memory_bytes`, `epoch_timeout_ms`).
- **`R2` (`ch02-shm-and-windows-ipc`, issues `#418`, `#419`)**:
  - **Windows SHM Transport (`#418`)**: Implement Windows named shared-memory mapping (`CreateFileMappingW`, `OpenFileMappingW`, `MapViewOfFile` in `shm.rs`) [^core-shm] and Windows Named Pipe attachment (`broker_attach.rs`, replacing `AttachError::UnsupportedPlatform`) [^core-attach]. Wire segment ownership cleanup (`cleanup.rs`) and named `ShmLeaseTable`, `SharedCache`, and `ShmStatementCache` open/create paths under `#[cfg(windows)]`.
  - **TTL-Aware SHM Cache Eviction (`#419`)**: Replace blind FIFO overwrite in the `SharedCache` overflow ring arena and inline probe table (`src/rs/vertebra-core/src/broker/cache/{layout,mod,ops}.rs`) [^core-cache]. Reclaim expired entries via TTL-first sweeps and CLOCK-aware eviction before evicting live entries, while preserving seqlock and `XxHash3_64` checks.
- **`R3` (`ch03-broker-and-change-streams`, issues `#400`, `#416`, `#417`)**:
  - **Postgres `pgoutput` v2 (`#400`)**: Support opt-in `pgoutput` protocol version `2` streaming transactions (`proto_version '2'`, `streaming 'on'`) in `PgOutputDecoder` (`pgoutput.rs`) [^pg-pgoutput], `ReplicationSession` (`stream.rs`), `ReplicationSupervisor`, and `AsyncPostgresChangeStreamSource`. Keep `ReplicationProtocolOptions::default()` at `proto_version = 1, streaming = false` so existing v1 callers stay unchanged, and decode `StreamStart`, `StreamStop`, `StreamCommit`, `StreamAbort`, and streamed DML tuples within bounded memory.
  - **Multi-Engine Change Streams (`#416`)**: Implement adapter-owned `change_stream.py` modules (`SyncChangeSource` and `AsyncChangeSource` [^db-capabilities]) on each driver's native feed beyond PostgreSQL and Spanner (`mongodb`, `mssql`, `oracle`, and `mysql`). Each adapter owns its checkpoint/resume logic and `ChangeFeed` spill integration with no new Rust replication crates and zero cross-adapter shared helper modules.
  - **Per-Lease Pinned Broker Transactions (`#417`)**: Implement per-`(pool_id, lease_slot)` pinned server transactions with `lease_generation` fencing, unleased autocommit isolation, stale eviction, and crash-rollback cleanup across all 7 existing non-Postgres `BrokerPoolBackend` capsules (`vertebra-mysql`, `vertebra-mssql`, `vertebra-oracle`, `vertebra-duckdb`, `vertebra-sqlite`, `vertebra-db2`, `vertebra-sybase`) [^db-capsule] matching `PostgresBrokerBackend`. Do not add `BrokerEngineCapsule` implementations for MongoDB, Databricks, Redis, or Valkey, and do not modify `DIALECT_TAG_*` in `vertebra-core`. Verify `pool_size > 1` multi-worker isolation and lease-expiry/SIGKILL rollback in `test_shm_broker.py` and `test_multiprocess_pool_sharing.py` [^broker-host].
- **`R4` (`ch04-sqlalchemy-dialects`, issues `#401`, `#403`, `#405`, `#408`, `#410`, `#412`)**:
  - Implement self-contained SQLAlchemy 2.1 sync and async dialects (`+vertebra`, `+vtb`, `+vertebra_async`, `+vtb_async`) over `vertebra.db.dbapi` and `_base.py` mixins. Covers DuckDB (`#401`, removing `duckdb-engine`), BigQuery (`#403`, removing `sqlalchemy-bigquery`), Spanner and Spangres (`#405`, removing `sqlalchemy-spanner`), IBM Db2 (`#408`), SAP ASE / Sybase (`#410`), and Databricks (`#412`) [^sa-dialects].
  - Keep every dialect's compiler, type map, inspector, and execution context local to its own module with zero cross-adapter shared helper modules and zero compatibility shims. Register new `[project.entry-points."sqlalchemy.dialects"]` entries in `pyproject.toml`, drop `duckdb-engine`, `sqlalchemy-bigquery`, and `sqlalchemy-spanner` pins, and keep core-wheel imports clean. Cloud-only dialect paths lacking live services get opt-in env-gated tests and `Refs` links.
- **`R5` (`ch05-django-backends`, issues `#402`, `#404`, `#406`, `#407`)**:
  - Implement self-contained Django `BaseDatabaseWrapper` backends (`DatabaseWrapperMixin` + `vertebra.db.dbapi`) [^django-backends] for DuckDB (`#402`), BigQuery (`#404`), Spanner (`#406`, removing `django-google-spanner`), and SQL Server (`#407`).
  - Each backend under `src/py/vertebra/extensions/django/db/backends/<engine>/` owns its own `Operations`, `Features`, `Introspection`, `SchemaEditor`, `Creation`, `Validation`, and cursor wrapper with zero cross-adapter shared helper modules or compatibility shims. Verify via driver doubles (and embedded `:memory:` for DuckDB), gating live BigQuery/Spanner paths behind env vars (`Refs`).
- **`R6` (`ch06-sqlspec-adapters`, issues `#409`, `#411`, `#413`, `#414`)**:
  - Implement self-contained SQLSpec adapters under `src/py/vertebra/extensions/sqlspec/adapters/` (`config.py`, `core.py`, `driver.py`, `data_dictionary.py`, `events.py`, `reconcile.py`, `_typing.py`, lazy `litestar.py`, `adk/`) for IBM Db2 (`#409`), SAP ASE / Sybase (`#411`), Databricks (`#413`), and Apache DataFusion (`#414`), exported from `adapters/__init__.py` [^sqlspec-adapters].
  - Keep each adapter's statement compilation, coercion, and error mapping isolated to its own package (zero cross-adapter shared helper modules or compatibility shims). Preserve `test_adapter_contract.py` parity and the `#552` `vertebra-core` vs `vertebra-server` isolation by updating `src/rs/vertebra-http/pyproject.toml` `[tool.maturin].exclude` [^server-pyproject] for the new `adapters/{db2,sybase,databricks,datafusion}/` modules and verifying `test_extension_wheels.py`, `make core-wheel-check`, and `make server-wheel-check`.
- **`R7` (`ch07-live-cloud-and-db-tests`, issues `#396`, `#415`)**:
  - **Live Google Cloud Embeddings (`#396`)**: Add opt-in live integration tests (`test_gcp_embeddings_live.py`) for `VertexEmbedder`, `GeminiEmbedder` [^google-embedder], multimodal inputs, and Google Cloud OAuth/OIDC token flows behind explicit env vars (`VERTEBRA_LIVE_GCP_EMBEDDINGS=1` and project/key vars), linked with `Refs #396`.
  - **CockroachDB Container & Live Cloud/Vendor Database Runs (`#415`)**: Expand `ConformanceGate.SUPPORTED_ENGINES` [^conformance-gate] (`bigquery`, `cockroachdb`, `databricks`, `spanner`, `spangres`), register `live_cloud`, `live_gcp`, and `live_cockroachdb` pytest markers, and add `vtb_cockroachdb_config` plus `test_cockroachdb_live.py`. Add env-gated live suites for Cloud SQL (`:3307`), AlloyDB (`:5433`), BigQuery, Spanner/Spangres, AWS RDS/Aurora DSQL SigV4, Azure Entra (`FEDAUTH`), and MSSQL `[MC-SQLR]` named instances with `Makefile` and `ci-full.yml` wiring, linked with `Refs #415`.
  - **OKF Knowledge & Limitation Sync**: Update `.agents/bundles/knowledge/` domain and limitation chapters for every resolved capability from `ch01`–`ch06`, and record every unverified cloud or vendor-service path across `ch01`–`ch07`.

### Non-Goals

- Do not re-plan or duplicate any task owned by `backlog-fixes` (`#436`–`#549`, `#552`) [^backlog-fixes-spec].
- Do not introduce cross-adapter shared helper modules or compatibility shims across `ch03` change streams, `ch04` dialects, `ch05` Django backends, or `ch06` SQLSpec adapters, and do not add new Rust replication crates for `#416`.
- Do not add `BrokerEngineCapsule` implementations for MongoDB, Databricks, Redis, or Valkey or edit `DIALECT_TAG_*` in `vertebra-core` under `#417`.
- Do not link `#396`, `#415`, or cloud-only dialect/backend verification with `Closes`; use `Refs` and keep live network tests skipped unless explicit opt-in environment variables are set.
- Do not create standalone `test_*remediation*.py` or `test_*audit*.py` files, and do not edit `.agents/bundles/knowledge/` limitation chapters before `ch07`.

### Failure Modes & Invariants

- **Core vs Server Wheel Contamination (`ch04`, `ch06`)**: Because `#552` places `extensions/sqlalchemy` (minus `store.py`) and `extensions/sqlspec` (minus `native.py` and `store.py`) in `vertebra-core`, any top-level import of `litestar`, `django`, `vertebra.framework`, or `vertebra.server` breaks `test_import_boundaries.py` and `make core-wheel-check`.
- **Cross-Platform SHM ABI Drift (`ch02`, `ch03`)**: Extending `SharedCache` metadata for TTL-aware eviction (`#419`) or adding Windows named-mapping headers (`#418`) must keep magic/version checks fail-closed and clean up handles without leaking `/dev/shm` or Windows kernel objects.
- **Unbounded `pgoutput` v2 Stream Memory (`ch03`)**: In-progress `pgoutput` v2 streaming transactions (`#400`) can interleave large aborted transactions; `PgOutputDecoder` and `ReplicationSession` must bound buffered stream state and discard aborted XIDs promptly.
- **Live Cloud CI Breakage (`ch04`, `ch05`, `ch07`)**: Tests that dial Vertex AI, Gemini, BigQuery, Spanner, or Databricks without checking opt-in env vars fail offline CI; default suites must exercise loopback or fake harnesses only.

### Alternatives Considered

| Decision | Selected Shape | Alternatives Rejected | Trade-Off (Module Depth, Locality, Adapter Count) |
| --- | --- | --- | --- |
| Stacked PR & Chapter DAG | 7 stacked subsystem chapters (`ch02 -> ch03`, `ch04 -> ch06`, `ch01..ch06 -> ch07`) built atop `backlog-fixes` [^backlog-fixes-spec] | (B) Single monolithic PR across all 23 issues; (C) 7 unlinked parallel PRs touching `test_shm_broker.py`, `vertebra-http/pyproject.toml`, and `knowledge/` concurrently | **Depth:** high (`1` cohesive subsystem per PR); **Locality:** `0` merge conflicts on `test_shm_broker.py`, `vertebra-http/pyproject.toml`, and OKF docs; **Adapters:** `0` temporary shims, whereas (B) is unreviewable and (C) collides in shared test, packaging, and limitation files. |
| Broker Pinning, `pgoutput` v2 & Change Streams (`ch03`) | Keep `ReplicationProtocolOptions::default()` at v1 (`proto_version=1, streaming=false`) with opt-in v2 [^pg-pgoutput], implement adapter-owned `change_stream.py` on each driver's native feed [^db-capabilities], and pin transactions per `(pool_id, lease_slot)` inside the 7 existing non-Postgres capsules [^db-capsule] | (B) Switch `START_REPLICATION` unconditionally to v2, add new Rust replication crates, and add capsules for MongoDB/Databricks/Redis/Valkey; (C) Extract cross-adapter Python/Rust CDC and pinning helper layers | **Depth:** high (preserves v1 wire parity, ABI v1 vtables, and per-engine semantics); **Locality:** isolated per adapter/crate with zero `vertebra-core` `DIALECT_TAG_*` churn; **Adapters:** `0` cross-adapter helpers or extra native crates. |
| Self-Contained Dialects, Backends & SQLSpec Adapters (`ch04`–`ch06`) | Build each dialect (`ch04`), Django backend (`ch05`), and SQLSpec adapter (`ch06`) directly over `vertebra.db.dbapi` / `vertebra.db.adapters.*` with per-engine helpers only [^sa-dialects] [^django-backends] [^sqlspec-adapters] | (B) Keep thin wrappers over `duckdb-engine`, `sqlalchemy-bigquery`, `sqlalchemy-spanner`, and `django-google-spanner`; (C) Extract a new cross-adapter helper package | **Depth:** high (each engine owns its SQL/type/DDL semantics without Python 3.14+ blockers); **Locality:** edits stay confined per engine directory; **Adapters:** `0` third-party wrappers or cross-adapter shims. |
| Opt-In Live Cloud & Multi-Engine Verification (`ch07`) | Gate live Google Cloud embeddings (`#396`) and CockroachDB/cloud/named-instance DB runs (`#415`) behind explicit env vars (`ConformanceGate`), link with `Refs`, and record unverified paths in OKF limitations [^conformance-gate] | (B) Mock cloud calls and mark `#396`/`#415` `Closes`; (C) Run live cloud suites unconditionally in PR CI | **Depth:** high (real end-to-end harnesses runnable on demand); **Locality:** isolated in `src/py/tests/integration/` and `ch07` docs; **Adapters:** `0`, avoiding false closure of (B) and secret/flake failures of (C). |

## 3. Documentation & OKF Knowledge Plan

Checklist status: `[4/4 document groups complete]`

| Target | Planned Update | Owning Chapter |
| --- | --- | --- |
| `.agents/bundles/knowledge/domains/frontend/{client-and-packaging-limitations,bundler-and-client-sdk,wasm}.md` | Document multi-module native bundler import resolution (`#397`) and WASI 0.2 Component Model linking (`#398`) | `ch07-live-cloud-and-db-tests` |
| `.agents/bundles/knowledge/domains/data/{shm-broker-limitations,postgres-limitations,database-driver-limitations,query-pipeline-cdc-and-tenancy}.md` | Document Windows SHM IPC (`#418`), TTL-aware SHM cache eviction (`#419`), opt-in `pgoutput` v2 (`#400`), adapter-owned multi-engine change streams (`#416`), per-lease pinned transactions in the 7 non-Postgres capsules (`#417`), and unverified vendor paths | `ch07-live-cloud-and-db-tests` |
| `.agents/bundles/knowledge/domains/{extensions/sqlalchemy-limitations,extensions/sqlspec-limitations,framework/framework-extension-limitations}.md` | Remove resolved third-party dialect/backend limits (`#401`–`#414`) and record cloud-only dialect/backend unverified paths | `ch07-live-cloud-and-db-tests` |
| `.agents/bundles/knowledge/{domains/agent/embeddings-limitations,testing/polyglot-test-matrix}.md` | Document opt-in live Google Cloud embeddings (`#396`) and CockroachDB/cloud/multi-engine conformance checks (`#415`) plus any unverified live-cloud limits | `ch07-live-cloud-and-db-tests` |

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Chapter | Issue Coverage | Primary Seams | Primary Verification |
| --- | --- | --- | --- | --- |
| `R1` Native bundler imports & WASI 0.2 | `ch01-bundler-and-wasi` | `#397`, `#398` | `src/rs/vertebra-bundler/src/{bundler,config}.rs`, `src/py/vertebra/build/_orchestrator.py`, `src/py/vertebra/_bundler.pyi`, `src/py/vertebra/wasm/__init__.py` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-bundler && uv run --no-sync pytest src/py/tests/unit/build/ src/py/tests/unit/wasm/test_wasm.py -q --tb=short` |
| `R2` Windows SHM & TTL cache eviction | `ch02-shm-and-windows-ipc` | `#418`, `#419` | `src/rs/vertebra-core/src/{shm,broker_attach,cleanup}.rs`, `src/rs/vertebra-core/src/broker/{mod.rs,cache/*}` | `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core && uv run --no-sync pytest src/py/tests/unit/cache/ src/py/tests/unit/extensions/broker/ -q --tb=short` |
| `R3` `pgoutput` v2, CDC & pinned broker capsules | `ch03-broker-and-change-streams` | `#400`, `#416`, `#417` | `src/rs/vertebra-postgres/src/replication/`, `src/py/vertebra/db/adapters/{mongodb,mssql,oracle,mysql}/change_stream.py`, `src/rs/vertebra-{mysql,mssql,oracle,duckdb,sqlite,db2,sybase}/`, `src/py/tests/unit/extensions/broker/test_shm_broker.py` | `make postgres-test && make {mysql,mssql,oracle,duckdb,sqlite,db2,sybase}-test && uv run --no-sync pytest src/py/tests/unit/db/ src/py/tests/unit/extensions/broker/test_shm_broker.py src/py/tests/integration/extensions/test_multiprocess_pool_sharing.py -q --tb=short` |
| `R4` Self-contained SQLAlchemy dialects | `ch04-sqlalchemy-dialects` | `#401`, `#403`, `#405`, `#408`, `#410`, `#412` | `src/py/vertebra/extensions/sqlalchemy/dialects/{duckdb,bigquery,spanner,db2,sybase,databricks,__init__}.py`, `pyproject.toml`, `src/rs/vertebra-http/pyproject.toml` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/ src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/build/packaging/test_extension_wheels.py -q --tb=short` |
| `R5` Self-contained Django backends | `ch05-django-backends` | `#402`, `#404`, `#406`, `#407` | `src/py/vertebra/extensions/django/db/backends/{duckdb,bigquery,spanner,mssql}/`, `src/py/vertebra/extensions/django/db/backends/__init__.py` | `uv run --no-sync pytest src/py/tests/unit/extensions/django/ -q --tb=short` |
| `R6` Self-contained SQLSpec adapters | `ch06-sqlspec-adapters` | `#409`, `#411`, `#413`, `#414` | `src/py/vertebra/extensions/sqlspec/adapters/{db2,sybase,databricks,datafusion}/`, `src/py/vertebra/extensions/sqlspec/adapters/__init__.py`, `src/py/vertebra/extensions/sqlspec/__init__.py`, `src/rs/vertebra-http/pyproject.toml` | `uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/ src/py/tests/unit/extensions/test_import_boundaries.py src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/build/packaging/test_extension_wheels.py -q --tb=short && make core-wheel-check && make server-wheel-check` |
| `R7` Live Google Cloud embeddings, CockroachDB/cloud DB runs & OKF sync | `ch07-live-cloud-and-db-tests` | `#396`, `#415` (`Refs`) | `src/py/tests/integration/conformance_gate.py`, `src/py/tests/integration/{conftest.py,embeddings/,db/}`, `Makefile`, `.github/workflows/ci-full.yml`, `.agents/bundles/knowledge/**` | `uv run --no-sync pytest src/py/tests/unit/db/test_conformance_gate.py -q --tb=short && bb validate --okf --strict --json` |

## 5. Implementation Plan

### Chapters

- [x] [7d76117] `ch01-bundler-and-wasi` — Native Bundler Import Resolution and WASI 0.2 Linking (`#397`, `#398`)
- [x] [7d76117] `ch02-shm-and-windows-ipc` — Windows SHM Transport and TTL-Aware SHM Cache Eviction (`#418`, `#419`)
- [x] [7d76117] `ch03-broker-and-change-streams` — Postgres pgoutput v2, Change Streams, and Broker Capsules (`#400`, `#416`, `#417`)
- [x] [7d76117] `ch04-sqlalchemy-dialects` — SQLAlchemy Dialects for DuckDB, BigQuery, Spanner, Db2, Sybase, and Databricks (`#401`, `#403`, `#405`, `#408`, `#410`, `#412`)
- [x] [7d76117] `ch05-django-backends` — Django Backends for DuckDB, BigQuery, Spanner, and SQL Server (`#402`, `#404`, `#406`, `#407`)
- [x] [7d76117] `ch06-sqlspec-adapters` — SQLSpec Adapters for Db2, Sybase, Databricks, and DataFusion (`#409`, `#411`, `#413`, `#414`)
- [x] [7d76117] `ch07-live-cloud-and-db-tests` — Live Google Cloud Embeddings and Cloud/Multi-Engine Database Runs (`#396`, `#415` `Refs`)

### Stacked PR & Verification Checkpoint

Each chapter lands as a signed-commit stacked PR respecting `chapters/index.md` dependency edges, built atop `backlog-fixes`. After each chapter, run the chapter-scoped quiet Ruff, Mypy, Clippy, Rust, and pytest checks. At `ch07`, verify opt-in live suites skip cleanly without credentials, run `make lint-all`, `make core-wheel-check`, `make server-wheel-check`, and `bb validate --okf --strict --json`.

## 6. Current State & Remaining Plan Snapshot

All 7 chapters (`ch01-bundler-and-wasi` through `ch07-live-cloud-and-db-tests`) and all 109 tasks of `backlog-large-features` are implemented (`status: implemented`, `state: active` awaiting user archive after PR stack merge), independently reviewed, and synchronized with OKF knowledge and limitation chapters across the 7 stacked PRs (`#565`–`#571`). Opt-in live cloud, vendor, and Windows CI paths (`#396`, `#415`, `#418`, and cloud-only dialect/backend verification) remain documented in `.agents/bundles/knowledge/` and linked with `Refs`.
