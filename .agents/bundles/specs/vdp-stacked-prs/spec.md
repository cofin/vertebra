---
type: Spec
flow_id: vdp-stacked-prs
title: "Vertebra Data Platform Stacked PRs (#718-#737)"
description: "Master stacked-PR roadmap resolving all 20 open Vertebra issues across pure-Rust drivers, Arrow streaming and C ABI, IPC, HTTP/2, storage signing, vertebra-wire, Snowflake, vertebra-lake, Oracle, BigQuery, MSSQL, CDC, ORDS, and DataFusion."
status: stable
state: active
planning_quality: standard
planning_degraded_reason: null
has_chapters: true
chapters:
  - ch01-optional-pyo3-and-upgrades
  - ch02-arrow-stream-and-c-abi
  - ch03-streaming-arrow-wire-vre2
  - ch04-ipc-cross-uid-slab-dbrpc
  - ch05-http-lame-duck-h2-otlp
  - ch06-storage-enterprise-signing
  - ch07-wire-pgwire-and-delta-sharing
  - ch08-wire-arrow-flight-sql
  - ch09-oracle-ecid-describe-wallet
  - ch10-bigquery-streaming-jobs-cancel
  - ch11-mssql-typed-arrow-export
  - ch12-snowflake-driver-and-wheel
  - ch13-lake-iceberg-and-ducklake
  - ch14-cdc-durable-checkpoints
  - ch15-ords-clean-break-and-api
  - ch16-datafusion-federation
current_chapter: ch16-datafusion-federation
current_task: "ch16:t01"
parent_flow: null
chapter_id: null
planning_status: complete
depends_on_chapters: []
replan_trigger: null
plan_revision: 2
plan_commit: "9e85026a8"
last_verified_checkpoint: "75203c46c"
last_reviewed_chapter: ch08-wire-arrow-flight-sql
last_reviewed_commit: "75203c46c"
generated:
  by: "flow/0.30.1"
  at: "2027-01-01T22:28:00Z"
verified:
  - by: "agent:code-reviewer"
    at: "2027-01-02T17:04:00Z"
    commit: "75203c46c"
  - by: "agent:code-reviewer"
    at: "2027-01-02T16:52:00Z"
    commit: "e18e45802"
  - by: "agent:code-reviewer"
    at: "2027-01-02T05:14:00Z"
    commit: "6f2a8d320"
  - by: "agent:code-reviewer"
    at: "2027-01-02T04:50:00Z"
    commit: "3d2bd9b15"
  - by: "agent:code-reviewer"
    at: "2027-01-02T04:29:00Z"
    commit: "4f63977c1"
  - by: "agent:code-reviewer"
    at: "2027-01-02T04:16:00Z"
    commit: "ae546338e"
  - by: "agent:code-reviewer"
    at: "2027-01-02T04:05:00Z"
    commit: "b6340af54"
  - by: "agent:code-reviewer"
    at: "2027-01-02T04:00:00Z"
    commit: "182b1beef"
  - by: "agent:code-reviewer"
    at: "2027-01-02T03:48:00Z"
    commit: "d979a1354"
  - by: "agent:code-reviewer"
    at: "2027-01-02T03:42:00Z"
    commit: "9ffab3f05"
  - by: "agent:code-reviewer"
    at: "2027-01-02T03:32:00Z"
    commit: "48de80298"
  - by: "agent:code-reviewer"
    at: "2027-01-02T03:26:00Z"
    commit: "dd33aaeda"
  - by: "agent:code-reviewer"
    at: "2027-01-02T03:20:00Z"
    commit: "f5b9ec4d9"
  - by: "agent:code-reviewer"
    at: "2027-01-02T02:27:00Z"
    commit: "4ad1d2188"
  - by: "agent:code-reviewer"
    at: "2027-01-02T00:43:00Z"
    commit: "b28f0f11b"
  - by: "agent:spec-reviewer"
    at: "2027-01-01T23:21:01Z"
    commit: "9e85026a8"
sources:
  - id: root-pyproject
    resource: repo:pyproject.toml
    title: "Root vertebra-core manifest, extras, and tool configuration"
  - id: server-pyproject
    resource: repo:crates/vertebra-http/pyproject.toml
    title: "vertebra-server package manifest and wheel include/exclude boundaries"
  - id: root-cargo
    resource: repo:Cargo.toml
    title: "Rust workspace members, Arrow 60.3.0 pins, and shared dependencies"
  - id: core-runtime
    resource: repo:crates/vertebra-core/src/runtime.rs::RuntimeConfig
    title: "Pure-Rust Tokio runtime holder under feature = runtime"
  - id: core-broker-attach
    resource: repo:crates/vertebra-core/src/broker_attach/unix.rs::verify_peer_uid
    title: "Unix UDS SCM_RIGHTS broker attachment and peer credential checks"
  - id: core-tiered-ring
    resource: repo:crates/vertebra-core/src/transport/ring_pair/tiered.rs::TieredRingSet
    title: "Tiered VRE2 response rings and 64 MiB overflow limit"
  - id: db-arrow-ffi
    resource: repo:crates/vertebra-db/src/arrow_ffi.rs::ArrowFfiInput
    title: "Shared Arrow FFI input and IPC validation helpers"
  - id: db-arrow-shm
    resource: repo:crates/vertebra-db/src/arrow_shm.rs::ThresholdArrowBatchWriter
    title: "Shared-memory Arrow IPC writer and naming helpers"
  - id: db-connection
    resource: repo:crates/vertebra-db/src/connection.rs::CancelHandle
    title: "Shared transport connection and CancelHandle trait"
  - id: db-wire-encode
    resource: repo:crates/vertebra-db/src/wire_encode.rs::RowWireEncoder
    title: "Native JSON and MessagePack row encoder"
  - id: py-arrow-wire
    resource: repo:crates/vertebra-py/src/db/arrow_wire.rs::ArrowRows
    title: "Arrow batch wire encoder to lift into vertebra-db"
  - id: py-response
    resource: repo:crates/vertebra-py/src/response.rs::snapshot_or_share
    title: "Zero-copy response body sharing for PyBytes and RawResponse"
  - id: http-server
    resource: repo:crates/vertebra-http/src/server.rs::ServerState
    title: "HTTP server accept loop, HealthEndpoint wiring, and graceful drain"
  - id: http-response
    resource: repo:crates/vertebra-http/src/response/mod.rs::dispatch_routed_request
    title: "HTTP request dispatch and body collection seam"
  - id: storage-signing
    resource: repo:crates/vertebra-storage/src/signing.rs::S3SignConfig
    title: "Multicloud S3 SigV4, GCS V4, Azure SAS, and HmacSigner presigning"
  - id: storage-oci
    resource: repo:crates/vertebra-storage/src/oci.rs::OciObjectStore
    title: "Native OCI Object Storage client and Cavage HTTP signer"
  - id: pg-encoder
    resource: repo:crates/vertebra-postgres/src/arrow/import/encoder.rs::BoundBatchEncoder
    title: "Zero-allocation Arrow-to-PostgreSQL binary row encoder"
  - id: oracle-session
    resource: repo:crates/vertebra-oracle/src/client/worker/session.rs::WorkerSession
    title: "Oracle worker session attribute flushing and command loop"
  - id: bq-client
    resource: repo:crates/vertebra-bigquery/src/client.rs::BigQueryClient
    title: "BigQuery REST v2 and Storage Read/Write client"
  - id: mssql-arrow
    resource: repo:crates/vertebra-mssql/src/arrow_export.rs::rows_to_record_batch
    title: "MSSQL TDS-to-Arrow batch exporter"
  - id: py-apex-session
    resource: repo:python/vertebra/extensions/apex/session.py::OracleSessionManager
    title: "Current APEX/Oracle session manager replaced by extensions.ords"
  - id: py-datafusion
    resource: repo:python/vertebra/db/adapters/datafusion/core.py::DataFusionCore
    title: "DataFusion SessionContext builder and table registration"
  - id: py-cdc-stream
    resource: repo:python/vertebra/db/driver/change_stream.py::BasePollingChangeStreamSource
    title: "Polling change-stream base and in-memory CAS checkpoint store"
  - id: py-broker-engines
    resource: repo:python/vertebra/extensions/broker/engines.py::BrokerEngineDiscovery
    title: "BrokerEngineCapsule discovery table"
  - id: wheel-verify
    resource: repo:tools/scripts/verify_wheels.py::COMPANION_SPECS
    title: "Companion wheel isolation verifier and package registry"
  - id: extras-check
    resource: repo:tools/scripts/check_extras.py
    title: "AST optional-import and companion module extras parity validator"
tags:
  - data-plane
  - stacked-prs
  - arrow
  - wire-protocols
  - lakehouse
  - ords
  - drivers
  - storage
---

# Vertebra Data Platform Stacked PRs (`#718`–`#737`)

<!-- truth: start -->
- Covers all 20 open GitHub issues (`#718`–`#737`) in 16 stacked PRs (`ch01`–`ch16`) organized across 4 parallel dependency tracks anchored on `main` @ `34d532ea0` (`feat/vdp-plan` @ `9e85026a8`).
- `ch01` upgrades Python, Rust, and TypeScript drivers and dependencies to latest compatible versions first and makes `pyo3` optional (`default = ["pyo3"]`) across all 14 driver crates and `vertebra-storage` with pure-Rust `vertebra_core::runtime`.
- Every chapter implements all features supported by the upgraded drivers; any upstream capability still absent after upgrading stays fail-closed and is logged as an explicit Upstream Blocker Review Note in `planner-notes.md`, task notes, and OKF limitation docs.
- Shared pure-Rust PostgreSQL codecs, OIDs, `TypeCatalog` core, and `BoundBatchEncoder` move into `vertebra-db::postgres` (`codecs-pg`), keeping `vertebra-wire` free of client/dialer dependencies and `PyInit__native` collisions.
- New companion addons add zero new top-level `python/vertebra/` namespaces: `vertebra-lake` lives at `python/vertebra/db/lake/` (`vertebra.db.lake._native`), `vertebra-wire` at `python/vertebra/extensions/wire/` (`vertebra.extensions.wire._native`), and `vertebra-snowflake` at `python/vertebra/db/adapters/snowflake/` (`vertebra.db.adapters.snowflake._native`).
- Clean-break ORDS migration (`ch15`) removes `python/vertebra/extensions/apex/` and `@vertebra/client/apex` with zero compatibility aliases, introducing `python/vertebra/extensions/ords/` (with `ords.apex`) and `@vertebra/client/ords` plus `@vertebra/client/ords/apex`.
- Critical path is 4 waves (`ch01` -> `ch02` -> `ch07`/`ch13` -> `ch08`/`ch16`); packaging manifest edits across the 3 new wheels stack cleanly in order `ch07` (`wire`) -> `ch12` (`snowflake`) -> `ch13` (`lake`).
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Vertebra `v0.14.0` ships a complete Rust-backed Python HTTP server, object storage client, and 14 native database driver wheels, yet 20 open issues (`#718`–`#737`) block pure-Rust embedding, multi-hundred-MiB Arrow streaming, protocol servers (`pgwire`, Delta Sharing, Arrow Flight), open lakehouse formats (Apache Iceberg and DuckLake), Snowflake connectivity, enterprise cloud presigning, Oracle/BigQuery/MSSQL/CDC completeness, clean-break ORDS integration, and real DataFusion federation.

This master roadmap organizes all 20 issues plus a baseline dependency refresh into 16 cohesive stacked PRs (`ch01`–`ch16`) with explicit cross-chapter task dependencies so independent tracks can be implemented and reviewed in parallel while dependent PRs stack cleanly on verified Rust and Python contracts.

### 1.2 Upstream Execution Baseline

- **Git Baseline**: `main` @ `34d532ea0` (`v0.14.0`), branch `feat/vdp-plan` @ `9e85026a8` (OKF bundle aligned and validated).
- **Dependency Upgrade Mandate**: `ch01:t01` upgrades Python, Rust, and TypeScript packages and drivers (`uv lock --upgrade`, `cargo update`, `bun update`, and compatible minor/major upgrades for `oracledb`, `google-cloud-bigquery`, `google-cloud-spanner`, `arrow-*`, `parquet`, `arrow-flight`, `duckdb`, `tiberius`, `object_store`, `datafusion`, `pyarrow`, `sqlspec`, `opentelemetry*`) before implementing feature work so every downstream chapter builds against latest upstream driver capabilities.
- **Upstream Blocker Policy**: Implement every feature supported by the upgraded driver or crate. If an upstream crate still omits a required hook after upgrading (for example, `oracledb::Connection::set_ecid`, in-memory PEM wallet loading without temp files, or custom `rustls::ClientConfig` on `oracledb` / `google-cloud-gax`), keep fail-closed behavior (or documented mode-`0600` zeroized ephemeral wallet directory where safe), never fabricate fake success, and record an **Upstream Blocker Review Note** for final user review.

### 1.3 Code Analysis & Interface Summary

| Track / Area | Files Examined (`path::Symbol`) | Public Interface & Dependency Category | Affected Docs & OKF Chapters |
| --- | --- | --- | --- |
| **Core Runtime, PyO3 & Arrow ABI** (`ch01`–`ch03`) | `crates/vertebra-core/src/runtime.rs::RuntimeConfig`, `crates/vertebra-db/src/{arrow_ffi.rs::ArrowFfiInput,arrow_shm.rs::ThresholdArrowBatchWriter,connection.rs::CancelHandle,wire_encode.rs::RowWireEncoder}`, `crates/vertebra-py/src/{response.rs::snapshot_or_share,db/arrow_wire.rs::ArrowRows}`, `crates/vertebra-core/src/transport/ring_pair/tiered.rs::TieredRingSet`, `python/vertebra/extensions/broker/engines.py::BrokerEngineDiscovery` | In-process (`vertebra_core::runtime`, `ArrowStreamSource`, `ArrowWireTranscoder`, `FFI_ArrowArrayStream`); Local-substitutable (`TieredRingSet`, `ShmRegion`, `GenericBrokerEngine`). | `knowledge/domains/data/database-drivers-and-dialers.md`, `broker-and-shm-leases.md`, `decisions/adr-010-direct-db-to-http-data-plane.md`, `product/tech-stack.md` |
| **IPC & HTTP Runtime** (`ch04`, `ch05`) | `crates/vertebra-core/src/{broker_attach/unix.rs::verify_peer_uid,shm/unix.rs,dbrpc/mod.rs}`, `crates/vertebra-http/src/{server.rs::ServerState,health.rs::HealthEndpoint,config/mod.rs::ServerConfig,response/mod.rs::dispatch_routed_request,tls.rs::TlsAcceptor,grpc.rs}` | Local-substitutable (Unix UDS `SCM_RIGHTS`, `memfd`, `/dev/shm` spill, loopback HTTP/2 + OTLP collector); In-process (`HealthState`, `PeerAuthPolicy`, `ResponseBody`). | `knowledge/architecture/ipc/ring-buffers-and-shm.md`, `architecture/http/ingress-and-routing.md`, `domains/telemetry/logging-tracing-and-genai.md`, `docs/usage/server-and-workers.md` |
| **Storage Signing & `vertebra-wire`** (`ch06`–`ch08`) | `crates/vertebra-storage/src/{signing.rs::S3SignConfig,oci.rs::OciObjectStore}`, `crates/vertebra-postgres/src/{arrow/import/encoder.rs::BoundBatchEncoder,codecs/numeric.rs,codecs/temporal.rs,types.rs}`, `crates/vertebra-http/src/{tls.rs,jwks.rs}`, `tools/scripts/{verify_wheels.py,_wheel_verify.py,check_extras.py}` | External boundary (STS, Entra UDK, OCI PAR HTTP mocks); Local-substitutable (loopback PGWire, Delta Sharing REST, Arrow Flight HTTP/2). | `knowledge/domains/storage/object-storage.md`, `domains/extensions/wire-protocols.md` (new), `domains/frontend/packaging-and-pgo.md`, `docs/usage/storage.md`, `docs/usage/storage-auth-and-signing.md`, `docs/usage/wire-protocols.md` (new) |
| **Oracle, BigQuery, MSSQL, Snowflake & Lakehouse** (`ch09`–`ch13`) | `crates/vertebra-oracle/src/{client/worker/session.rs::WorkerSession,dialer.rs,config.rs}`, `crates/vertebra-bigquery/src/{client.rs::BigQueryClient,codec.rs,arrow_ipc.rs}`, `crates/vertebra-mssql/src/{arrow_export.rs::rows_to_record_batch,bulk_load.rs}`, `crates/vertebra-databricks/`, `python/vertebra/db/registry.py` | Remote-owned (Oracle, BigQuery, MSSQL, Snowflake, Iceberg REST Catalog) tested via wire/HTTP mocks and conformance suites; Local-substitutable (DuckLake SQLite/DuckDB + local/memory object store). | `knowledge/domains/data/{database-drivers-and-dialers.md,gcp-bigquery-and-spanner-drivers.md,database-driver-limitations.md,lakehouse.md}`, `docs/usage/lakehouse.md` (new) |
| **CDC, ORDS/APEX & DataFusion** (`ch14`–`ch16`) | `python/vertebra/db/driver/change_stream.py::BasePollingChangeStreamSource`, `python/vertebra/extensions/apex/{session.py,bridge.py,gateway.py,openapi.py}`, `js/vertebra-client/src/apex/index.ts`, `python/vertebra/db/adapters/datafusion/{core.py,driver.py,config.py}` | Local-substitutable (`SQLCheckpointStore` on SQLite/DuckDB, `ObjectStoreCheckpointStore` on `MemoryConfig`, `DataFusionEngine` 55.0.0); External boundary (ORDS HTTP mocks). | `knowledge/domains/data/query-pipeline-cdc-and-tenancy.md`, `domains/extensions/oracle-ords.md` (replaces `oracle-apex.md`), `docs/reference/extensions/ords.md`, `docs/reference/typescript-client/index.md` |

### 1.4 Relevant OKF Knowledge Chapters & Skills

- **Product & Workflow**: [`product/product.md`](../../product/product.md), [`product/product-guidelines.md`](../../product/product-guidelines.md), [`product/tech-stack.md`](../../product/tech-stack.md), [`knowledge/workflow.md`](../../knowledge/workflow.md).
- **Architecture & Domains**: [`knowledge/architecture/http/ingress-and-routing.md`](../../knowledge/architecture/http/ingress-and-routing.md), [`knowledge/architecture/ipc/ring-buffers-and-shm.md`](../../knowledge/architecture/ipc/ring-buffers-and-shm.md), [`knowledge/domains/data/database-drivers-and-dialers.md`](../../knowledge/domains/data/database-drivers-and-dialers.md), [`knowledge/domains/data/gcp-bigquery-and-spanner-drivers.md`](../../knowledge/domains/data/gcp-bigquery-and-spanner-drivers.md), [`knowledge/domains/data/broker-and-shm-leases.md`](../../knowledge/domains/data/broker-and-shm-leases.md), [`knowledge/domains/data/query-pipeline-cdc-and-tenancy.md`](../../knowledge/domains/data/query-pipeline-cdc-and-tenancy.md), [`knowledge/domains/storage/object-storage.md`](../../knowledge/domains/storage/object-storage.md), [`knowledge/domains/extensions/oracle-ords.md`](../../knowledge/domains/extensions/oracle-ords.md), [`knowledge/domains/frontend/packaging-and-pgo.md`](../../knowledge/domains/frontend/packaging-and-pgo.md), [`knowledge/decisions/adr-010-direct-db-to-http-data-plane.md`](../../knowledge/decisions/adr-010-direct-db-to-http-data-plane.md).
- **Project Skills**: `runtime-ipc`, `http-ingress`, `pyo3-bridge`, `python-framework`, `typescript-client`, and paired `review-*` skills in [`.agents/skills/index.md`](../../../skills/index.md).

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Functional Requirements (`R01`–`R21`)

- **R01 (Upgrades)**: Upgrade all Python, Rust, and TypeScript drivers and dependencies to latest compatible versions (`uv`, `cargo`, `bun`) and verify green builds before feature implementation.
- **R02 (`#718`)**: Make `pyo3` optional (`default = ["pyo3"]`, `pyo3 = ["dep:pyo3", ...]`) across all 14 database driver crates and `vertebra-storage`; gate `build.rs` `pyo3_build_config` on `CARGO_FEATURE_PYO3` + `CARGO_CFG_UNIX`; strip `"pyo3"` from `[dev-dependencies]` `vertebra-resp` in `redis`/`valkey`; lift pure-Rust `PlanLruCache` (`plan_cache.rs`), `lock_state` (`sync_util.rs`), and `DbErrorClass`/`SqlStateCategory`/`classify_sqlstate` (`errors.rs`) out of `#[cfg(feature = "pyo3")]` modules in `vertebra-db`; migrate all 13 `vertebra_db::py_broker::next_shm_name` call sites across 11 driver crates to `vertebra_db::arrow_shm::next_shm_name`; extract pure-Rust `vertebra_core::runtime` (`feature = "runtime"`, re-exported by `vertebra_db::runtime`) so pure-Rust binaries link zero `libpython` symbols.
- **R03 (`#733`)**: Define pure-Rust `ArrowStreamSource` paired with `CancelHandle` in `crates/vertebra-db` across Arrow-capable Rust drivers, add `DIALECT_TAG_DATABRICKS` / `DIALECT_TAG_MONGODB` to `vertebra-core/src/broker/mod.rs`, and wire `BrokerEngineDiscovery` streaming broker capsules for BigQuery, Databricks, and DuckDB.
- **R04 (`#736`)**: Expose pure-Rust Arrow C Data Interface (`FFI_ArrowArray`, `FFI_ArrowSchema`, `FFI_ArrowArrayStream`), direct `ArrowStreamSource -> FFI_ArrowArrayStream` conversion, and raw Arrow IPC stream `Bytes` boundaries in `crates/vertebra-db` without `pyo3`.
- **R05 (`#720`)**: Lift `arrow_wire.rs` from `crates/vertebra-py` into `crates/vertebra-db` as streaming `ArrowWireTranscoder` (`write_head`, `write_batch`, `write_tail` for JSON array, NDJSON, enveloped JSON, MsgPack, Arrow IPC); share `ArrowCursor` buffers zero-copy (slicing past the 16-byte `VTBARROW` header) in `crates/vertebra-py/src/response.rs::snapshot_or_share`; generalize `VRE2` with `FLAG_ARROW_SHM_REF` and progressive `FLAG_STREAMING` chunk fallback to stream >100 MiB past the 64 MiB `MAX_OVERFLOW_RESPONSE_SIZE` cap with bounded memory.
- **R06 (`#725`)**: Add opt-in Unix `PeerAuthPolicy` (`SameUid` default `0o700`/`0o600`, `AllowGid(gid)` `0o750`/`0o660`, `AllowUids(Vec<u32>)` UID-allowlisted `SO_PEERCRED`/`getpeereid` + constant-time shared secret) to `BrokerAttachServer` and Unix SHM; add bounded `ArrowSlabRing` over `SCM_RIGHTS` `memfd`/`shm_open` with `/dev/shm` headroom file-backed mmap spill; expose cross-process DBRPC / Arrow-stream SPSC ring endpoint over UDS + `SCM_RIGHTS`.
- **R07 (`#726`)**: Wire `ServerConfig.lame_duck_duration` into `vertebra-http` `server.rs` and `HealthEndpoint` (`/readyz` `503` while `/healthz` stays `200` during pre-drain window); add configurable ALPN to `TlsAcceptor`; add a Rust-level streaming HTTP/2 request-body and boxed `ResponseBody` pass-through hook bypassing full-body `collect()` for streaming gRPC / `tonic` / Arrow Flight routes; add feature-gated `otel-otlp` (`tracing-opentelemetry` + `opentelemetry-otlp` `grpc-tonic`) wired to `W3cTraceContext`.
- **R08 (`#724`)**: Add S3 STS `session_token` (`X-Amz-Security-Token`) to `S3SignConfig` and Python `SigningConfig`; add Azure Entra ID User Delegation Key fetch/caching and User Delegation SAS (`skoid`/`sktid`/`skt`/`ske`/`sks`/`skv`) in Rust and Python; add dynamic object-scoped OCI PAR creation (`create_par` over existing Cavage signer) in `vertebra-storage` and `vertebra.storage`.
- **R09 (`#722`)**: Lift shared pure-Rust PostgreSQL codecs (`numeric`, `temporal`, OIDs, `TypeCatalog` core, and `BoundBatchEncoder`) into `vertebra-db::postgres` (`codecs-pg`), and create companion crate/wheel `crates/vertebra-wire` + `python/vertebra/extensions/wire/` (`vertebra-core[wire]`) with `vertebra_wire::pgwire` (v3 startup/SSL/Cancel, SCRAM-SHA-256, binary + text Arrow `DataRow`, bounded `VARCHAR(N)` `atttypmod`, simple + extended query state machine, pluggable `CatalogProvider` + `QueryExecutor`).
- **R10 (`#723`)**: Add feature-gated `vertebra_wire::delta_sharing` inside `crates/vertebra-wire` implementing all Delta Sharing REST endpoints (`/shares`, `/schemas`, `/tables`, `/all-tables`, `/version`, `/metadata`, `/query` NDJSON with `predicateHints`/`jsonPredicateHints`/`limitHint`/`version`/`timestamp`), `ShareTableProvider`, `JwksVerifier`/Bearer auth, and `vertebra-storage` presigned URLs.
- **R11 (`#737`)**: Add feature-gated `vertebra_wire::flight` inside `crates/vertebra-wire` using `arrow-flight` (matched to workspace Arrow version), workspace `tonic`/`prost`, `vertebra-http` streaming HTTP/2 pass-through (`R07`), `TlsAcceptor`/`JwksVerifier`, and `ArrowStreamSource` (`R03`), implementing core Flight RPCs (`Handshake`, `ListFlights`, `GetFlightInfo`, `GetSchema`, `DoGet`, `DoPut`, `DoExchange`, `ListActions`, `DoAction`) and Flight SQL commands backed by `FlightSqlService`.
- **R12 (`#719`)**: Forward `attrs.ecid` onto Oracle connections in `WorkerSession::ensure_connected_and_flush_attrs` and `dial_oracledb_inner` and clear/reset `ecid` on pool return (implementing direct `oracledb` wire API if available after `R01` upgrade, or documenting any remaining upstream gap per Section 1.2).
- **R13 (`#732`)**: Add `Describe` parse-only `WorkerCommand`, `proxy_user`, configurable `session_timezone`, `LONG`/`CLOB` dictionary view conformance tests, and—per upgraded `oracledb` capability—in-memory wallet loading (zeroized mode-`0600` ephemeral fallback only if upstream still requires a directory) and `tls_profile="strict"` (or fail-closed review note if upstream still lacks custom `rustls::ClientConfig`).
- **R14 (`#721`)**: Enable `arrow-ipc` LZ4/ZSTD decompression and permit supported `BodyCompression` in `validate_ipc_record_batch`; add backpressured `read_table_stream` over bounded `mpsc`; add `submit_query_job_and_wait -> DestinationTableRef` (`configuration.query.destinationTable`), `cancel_job`, Storage Read `offset` resume verification, `TableModifiers.snapshot_time`, and gRPC `ca_pem` via `with_extension(ClientTlsConfig)` (plus `tls_profile="strict"` if upgraded `google-cloud-gax` supports custom `rustls::ClientConfig`, else fail-closed review note).
- **R15 (`#735`)**: Export MSSQL TDS `Decimaln`/`Numericn(p, s)` as `DataType::Decimal128(p, s)`, `Timen` as `DataType::Time64(TimeUnit::Nanosecond)`, and `Guid` as `DataType::FixedSizeBinary(16)` (with Arrow UUID canonical extension metadata and verified `bulk_load.rs` round-trip fidelity).
- **R16 (`#727`)**: Create optional companion crate/wheel `crates/vertebra-snowflake` + `python/vertebra/db/adapters/snowflake/` (`vertebra-core[snowflake]`, `snowflake://`) with key-pair JWT (`jsonwebtoken` + `aws-lc-rs`), OAuth/external-token, SQL REST API v2 async submit/poll/cancel, origin-isolated `PresignedDownloader` streaming Arrow IPC chunks into `ArrowStreamSource` + `ShmArrowStreamWriter`, `DatabaseRegistry`, DB-API, SQLAlchemy, and SQLSpec adapters.
- **R17 (`#728`)**: Create optional companion crate/wheel `crates/vertebra-lake` + `python/vertebra/db/lake/` (`vertebra-core[lake]`, `default = ["pyo3", "iceberg", "ducklake"]`) with format-neutral `LakeCatalog`/`LakeTable`/`TableSnapshot`/`TableScanBuilder` over `parquet` + `vertebra-storage`, Apache Iceberg REST + object-store catalog, DuckLake SQL catalog over Vertebra SQL drivers with DuckDB 2.0 `ducklake` interop and metadata-only Iceberg <-> DuckLake snapshot projection, and typed Python sync/async APIs.
- **R18 (`#734`)**: Add dialect-neutral `SyncSQLCheckpointStore` / `AsyncSQLCheckpointStore` (Oracle, PostgreSQL, SQLite, DuckDB atomic upsert/CAS) and ETag-CAS `SyncObjectStoreCheckpointStore` / `AsyncObjectStoreCheckpointStore` (`PutMode::Update`) in `python/vertebra/db/driver/change_stream.py`, wired into `OracleChangeStream` and generic polling `ChangeFeed`s.
- **R19 (`#729`)**: Clean-break replace `python/vertebra/extensions/apex/` with `python/vertebra/extensions/ords/` (`session`, `client`, `duality`, `server`, `apex`) and `@vertebra/client/apex` with `@vertebra/client/ords` + `@vertebra/client/ords/apex` (zero deprecated aliases); fix live `AsyncOraclePool` (`lease()`/`acquire()`+`release(discard=True)`, `set_session_attrs`) crashes; separate opt-in `ApexSessionManager`; add asymmetric JWKS RS256/ES256 + leeway verification; persist `ApexOfflineSyncEngine` via pluggable `AsyncCacheStore` / `SQLSpecStore`.
- **R20 (`#730`)**: Build `vertebra.extensions.ords.server` (`?q={...}` QBE parser, `limit`/`offset`/`orderBy`, canonical ORDS JSON envelope, `Accept: application/vnd.apache.arrow.stream` negotiation) and complete `vertebra.extensions.ords.{client,duality,apex}` auth (OAuth2 client-credentials, Bearer, custom headers), canonical `/ords/<schema>/<view>/` full CRUD + QBE + ETag `If-Match`, all HTTP verbs, and typed `ORDSError`.
- **R21 (`#731`)**: Upgrade `DataFusionEngine` (`datafusion` 55+) to register native `datafusion.object_store` + `register_listing_table` partitioned scans and `vertebra-lake` Iceberg/DuckLake tables, add pushdown relational `TableProvider` wrappers (`pyarrow.dataset.Dataset` projection/filter pushdown + streaming early-stop for `LIMIT` over `__arrow_c_stream__`) for `oracle`, `postgres`, `duckdb`, `bigquery`, `snowflake`, and `spanner`, and implement `execute_arrow()` / `stream_arrow_ipc()` with bound parameters on `ApexFederatedQuery` in `vertebra.extensions.ords.apex`.

### 2.2 Shared Cross-Chapter Contracts

#### Pure-Rust Runtime & Optional PyO3 Feature Contract (`ch01`)
- `crates/vertebra-core`: `runtime = ["tokio/rt", "tokio/rt-multi-thread"]`, `pyo3 = ["dep:pyo3", "runtime"]`. Public module `vertebra_core::runtime::{RuntimeConfig, configure_runtime, set_embedded_runtime_handle, runtime_handle, block_on_runtime}` (re-exported by `vertebra_core::py_async` when `feature = "pyo3"` and by `vertebra_db::runtime` when `feature = "runtime"`).
- All 14 driver crates + `vertebra-storage` (plus `build.rs` target `CARGO_CFG_UNIX` alignment in `vertebra-db` and `vertebra-resp`): `default = ["pyo3"]`, `pyo3 = ["dep:pyo3", ...]`, `extension-module = ["pyo3", "pyo3/extension-module"]`. `#[pymodule(name = "_native", gil_used = false)]` is strictly gated on `#[cfg(feature = "pyo3")]` so linking a driver or `vertebra-storage` with `default-features = false` emits zero `PyInit__native` symbols and zero `libpython` linkage.

#### Pure-Rust Arrow Streaming & C Data Interface Contract (`ch02`)
- `crates/vertebra-db/src/cancel.rs` (unconditional, re-exported in `crates/vertebra-db/src/connection.rs` when `feature = "transport"`): owns `BoxFuture`, `CancelHandle`, and `TransportError` so `ArrowStreamSource` and `arrow_c_abi.rs` compile under `--no-default-features --features arrow-ffi` (`arrow-ffi` implies `runtime`, `dep:bytes`, and `dep:tokio` with `sync`) without pulling in SQL transport/TLS crates (`rustls`/`rcgen`/`socket2`).
- `crates/vertebra-db/src/arrow_stream.rs`:
  - `pub trait ArrowStreamSource: Send + Unpin { fn schema(&self) -> SchemaRef; fn poll_next_batch(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<RecordBatch, TransportError>>>; fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>>; }` plus async extension `next_batch(&mut self)` and sync `RecordBatchReader` adapter (`ArrowStreamBlockingReader`) using `vertebra_db::runtime::block_on_runtime`.
- `crates/vertebra-db/src/arrow_c_abi.rs`:
  - Pure-Rust (`arrow-ffi`, no `pyo3`) conversions: `export_record_batch_ffi(&RecordBatch) -> Result<(FFI_ArrowArray, FFI_ArrowSchema), TransportError>`, `unsafe fn import_record_batch_ffi(FFI_ArrowArray, &FFI_ArrowSchema) -> Result<RecordBatch, TransportError>`, `export_stream_ffi(Box<dyn ArrowStreamSource>) -> FFI_ArrowArrayStream`, `import_stream_ffi(FFI_ArrowArrayStream) -> Result<Box<dyn ArrowStreamSource>, TransportError>`, and raw IPC `Bytes` frame encoders/decoders.
- `BaseBrokerTransport` (`python/vertebra/extensions/broker/transport.py`): adds `7` (`bigquery`) and `13` (`databricks`) to `_SUPPORTED_BROKER_DIALECT_TAGS` and `"databricks": 13` / `"mongodb": 14` to `_DIALECT_TAGS` alongside `BrokerEngineDiscovery::ENGINE_MODULES`.

#### Cross-Crate Wire, IPC & HTTP Pass-Through Contracts (`ch03`, `ch05`, `ch07`, `ch08`)
- **`VRE2` `FLAG_ARROW_SHM_REF` & Streaming Fallback (`ch03`)**: Because `crates/vertebra-http` depends on `vertebra-core` (not `vertebra-db`), `FLAG_ARROW_SHM_REF` (`1 << 8`) and its `VASR` descriptor codec live in `crates/vertebra-core/src/ipc.rs`. `ShmRegion::disarm_unlink(&self)` uses interior mutability (`AtomicBool`) coordinated with `ShmCapsule`/`ArrowCursorReleaseGuard`; `Response`/`PreparedRawBody` carry `ArrowShmHandoff` metadata; and `SHM_RESPONSE_LOCK` is released before entering streaming fallback to prevent self-deadlock.
- **HTTP/2 Streaming & ALPN Hooks (`ch05` -> `ch07`, `ch08`)**: `crates/vertebra-http` exposes `TlsAcceptor::from_config_with_alpn` (allowing empty or `postgresql` ALPN for `pgwire`), `ServerState::with_tls_acceptor`, 3-variant `ResponseBody::{Full, Stream, Boxed(UnsyncBoxBody<Bytes, BoxError>)}` (dropping `+ Sync` so `tonic::body::Body` compiles cleanly), `OwnedAdmissionPermit` + `PermitGuardBody` (matching streaming services before backpressure and inspecting trailing `grpc-status`), and `StreamingService` / `StreamingBody` / `StreamingRequestContext` (carrying `peer_identity: Option<Arc<ClientIdentity>>`) mounted on `ServerState` for `ch08` Arrow Flight `FlightServer::bind`.
- **Shared PostgreSQL Codecs (`ch07`)**: Pure-Rust `PgCodecError` (`From<PgCodecError> for PostgresError`), `numeric`, `temporal`, OID constants, `TypeCatalog` core (keeping `discover` on an extension trait in `vertebra-postgres`), `BoundBatchEncoder` (with pluggable fallback hook), and unified mixed-format `PgDataRowEncoder` live in `crates/vertebra-db/src/postgres/` under `codecs-pg` (+ `arrow-ffi`).

#### Companion Wheel Packaging Checklist (`ch07`, `ch12`, `ch13`)
Every new optional companion wheel (`vertebra-wire`, `vertebra-snowflake`, `vertebra-lake`) updates the exact same repository surface without adding top-level `python/vertebra/` packages. Shared packaging manifest edits stack strictly in order `ch07:t04 -> ch12:t04 -> ch13:t04`, and each stacked PR executes in its own isolated branch/worktree:
1. `crates/vertebra-<pkg>/{Cargo.toml,build.rs,pyproject.toml,README.md,src/lib.rs}` (`default = ["pyo3", ...]`, `gil_used = false`, `dependencies = ["vertebra-core==<version>"]`, `python-packages = []`, PEP 639 metadata).
2. Python package + `_native.pyi`: `python/vertebra/extensions/wire/` (`wire`), `python/vertebra/db/adapters/snowflake/` (`snowflake`), `python/vertebra/db/lake/` (`lake`).
3. Root `pyproject.toml`: `[project.optional-dependencies]` and `[tool.uv.sources]` (plus `sqlalchemy.dialects` for `snowflake`), plus sibling `pyproject.toml` excludes where required.
4. `crates/vertebra-http/pyproject.toml`: mirrored extra in `[project.optional-dependencies]`, plus `**/python/vertebra/extensions/wire/**` in `[tool.maturin].exclude` (`python/vertebra/db/**` is already excluded).
5. `Makefile`: `EXTENSIONS` / `DB_EXTENSIONS`, `TEST_ENGINES` (for `snowflake` and `lake`, with `ENGINE_RS_ARGS_lake` for catalog-feature test flags), `RS_CRATE_MIN_LINES` if needed, and non-default feature coverage (`otel-otlp`, `delta-sharing`, `flight`) in `lint-rs`/`rs-test`.
6. `tools/scripts/verify_wheels.py` (`CompanionPackage` / `WheelPackage` + `COMPANION_SPECS`) and `tools/scripts/_wheel_verify.py` (`_CORE_EXTENSION_FILES`, `_CORE_REQUIRED_EXTENSION_FILES`, `_SERVER_ONLY_EXTENSION_PREFIXES`).
7. `tools/scripts/check_extras.py`: `_resolve_companion_native_module` mapping `vertebra.extensions.wire._native` -> `"wire"` and `vertebra.db.lake._native` -> `"lake"`.
8. `.github/workflows/release.yaml`: `build_wheels` matrix adding non-excluded group `wire-platform` (`p1: wire`, `p2: snowflake`, `p3: lake`), Windows `delvewheel --namespace-pkg`, `build_sdist`, `test_wheels` (`expected_count` advancing `14 -> 15 -> 16 -> 17` and `18 -> 19 -> 20 -> 21`, export checks, `mod_path`), `verify_dists`, `upload_pypi`.
9. Runtime thread-name unit test (`format_runtime_thread_name_and_worker_resolution` in `crates/vertebra-core/src/runtime.rs` enforcing `<= 15` bytes: `vtb-wire`, `vtb-snowflake`, `vtb-lake`), `.agents/skills/review-core/references/areas.toml`, `tests/unit/test_freethreaded_gil.py` (`_IMMUTABLE_PYCLASSES`), `tests/unit/db/test_optional_driver_wheels.py` parametrize lists, and `tests/unit/build/packaging/test_extension_wheels.py`.

#### Stacked PR & Merge Ordering Graph

```text
Wave 1:  ch01 (#718 + upgrades) [base: main]
            │
Wave 2:  ├── ch02 (#733+#736 ArrowStreamSource + C ABI + OLAP broker)
         ├── ch05 (#726 HTTP lame-duck + H2 streaming pass-through + OTLP)
         ├── ch06 (#724 S3 STS + Azure UDK SAS + OCI dynamic PAR)
         └── ch09 (#719+#732 Oracle ECID + Describe + wallet/TLS + proxy_user + tz)
            │
Wave 3:  ├── ch03 (#720 streaming ArrowWireTranscoder + VRE2)           [after ch02]
         ├── ch04 (#725 cross-UID attach + ArrowSlabRing + DBRPC)       [after ch02]
         ├── ch10 (#721 BigQuery streaming Read + jobs + cancel)        [after ch02]
         ├── ch11 (#735 MSSQL Decimal128/Time64/UUID Arrow export)      [after ch02]
         ├── ch07 (#722+#723 vertebra-wire pgwire + delta-sharing)      [after ch02, ch05, ch06]
         ├── ch12 (#727 vertebra-snowflake driver + wheel)              [after ch02; pack stack after ch07]
         ├── ch13 (#728 vertebra-lake Iceberg + DuckLake)               [after ch02, ch06; pack stack after ch12]
         ├── ch14 (#734 SQL + ObjectStore CDC checkpoints)              [after ch06]
         └── ch15 (#729+#730 clean-break ORDS + APEX + server/client)   [after ch09]
            │
Wave 4:  ├── ch08 (#737 vertebra-wire Arrow Flight + Flight SQL)        [after ch05, ch07]
         └── ch16 (#731 DataFusion ListingTable + lake + pushdown)      [after ch02, ch12, ch13, ch15]
```

### 2.3 Public-Surface Change Register (`PY-14`)

| Chapter | Change Kind | Old Public Surface | New Public Surface | Justification |
| --- | --- | --- | --- | --- |
| `ch01` | Additive (Rust) | `vertebra_core::py_async::{RuntimeConfig, set_embedded_runtime_handle, runtime_handle, block_on_runtime}` | Pure-Rust `vertebra_core::runtime::*` and `vertebra_db::runtime::*`; `default = ["pyo3"]` on 14 drivers + `vertebra-storage` | Enables zero-`libpython` linking (`#718`) while keeping Python defaults unchanged. |
| `ch02` | Additive (Rust/Py) | Driver-local Arrow streams; 8 `BrokerEngineDiscovery` modules | `vertebra_db::{ArrowStreamSource, arrow_c_abi::*}`; `BrokerEngineDiscovery` adds `bigquery`, `databricks` | Cross-engine streaming and Arrow version decoupling (`#733`, `#736`). |
| `ch03` | Additive (Rust) | `vertebra_py::db::arrow_wire` | `vertebra_db::arrow_wire::ArrowWireTranscoder`; `VRE2` `FLAG_ARROW_SHM_REF` + progressive chunks | Constant-memory >64 MiB Arrow-to-HTTP streaming (`#720`). |
| `ch04` | Additive (Rust) | `BrokerAttachServer::bind` (same-UID only) | `PeerAuthPolicy::{SameUid, AllowGid, AllowUids}`, `ArrowSlabRing`, UDS cross-process DBRPC endpoint | Multi-user local IPC and bounded Arrow SHM (`#725`). |
| `ch05` | Additive (Rust) | `ServerConfig` (no lame-duck); buffered `dispatch_routed_request` | `ServerConfig.lame_duck_duration`, `TlsAcceptor` configurable ALPN, streaming HTTP/2 pass-through hook, `otel-otlp` feature | K8s readiness drain, streaming gRPC/Flight, Rust OTLP (`#726`). |
| `ch06` | Additive (Rust/Py) | `S3SignConfig`, `AzureSasConfig`, `OciParConfig` | `session_token` on S3 signing, Azure User Delegation SAS, dynamic `create_par` on OCI | Enterprise workload-identity presigning (`#724`). |
| `ch07` | New Extra | None | `vertebra-core[wire]`, `crates/vertebra-wire` (`pgwire`, `delta-sharing`), `python/vertebra/extensions/wire/` | Modular DB/analytical protocol server (`#722`, `#723`). |
| `ch08` | Additive (Rust/Py) | `vertebra-wire` (`pgwire`, `delta-sharing`) | Cargo feature `flight` (`vertebra_wire::flight`) + `FlightSqlService` | Arrow Flight & Flight SQL over HTTP/2 (`#737`). |
| `ch09` | Additive/Fix | `OracleConfig` (no `proxy_user`, hardcoded UTC) | `proxy_user`, `session_timezone`, `describe()`, in-memory wallet material, `ecid` forwarding | Oracle tracing and Autonomous DB completeness (`#719`, `#732`). |
| `ch10` | Additive (Rust/Py) | Buffered `read_table_to_shm_arrow` | `read_table_stream`, `submit_query_job_and_wait -> DestinationTableRef`, `cancel_job`, `snapshot_time`, gRPC `ca_pem` | Streaming BigQuery execution and control (`#721`). |
| `ch11` | Behavior Fix | MSSQL `Decimaln`/`Timen`/`Guid` -> `Utf8` | Typed `Decimal128(p, s)`, `Time64(Nanosecond)`, `FixedSizeBinary(16)` | Exact Arrow type fidelity matching `bulk_load.rs` (`#735`). |
| `ch12` | New Extra | None | `vertebra-core[snowflake]`, `crates/vertebra-snowflake`, `python/vertebra/db/adapters/snowflake/`, `snowflake://`, SQLAlchemy + SQLSpec adapters | Native Snowflake driver parity (`#727`). |
| `ch13` | New Extra | None | `vertebra-core[lake]`, `crates/vertebra-lake` (`iceberg`, `ducklake`), `python/vertebra/db/lake/` | Native Apache Iceberg and DuckLake engine (`#728`). |
| `ch14` | Additive (Py) | `MemoryOracleCheckpointStore` only | `Sync/AsyncSQLCheckpointStore`, `Sync/AsyncObjectStoreCheckpointStore` in `vertebra.db.driver.change_stream` | Crash-safe CDC checkpoints across engines (`#734`). |
| `ch15` | Breaking (`!`) | `python/vertebra/extensions/apex/`; `ApexOpenAPIGenerator`; `@vertebra/client/apex` | `python/vertebra/extensions/ords/` (`session`, `client`, `duality`, `server`, `apex`); `ORDSOpenAPIGenerator`; `@vertebra/client/ords` + `@vertebra/client/ords/apex`; `ORDSError` | Clean-break domain scope with zero deprecated aliases (`#729`, `#730`). |
| `ch16` | Additive (Py) | Single-file RAM download; `NotSupportedError` for relational sources | `DataFusionEngine` native `ListingTable`, `vertebra-lake`, pushdown relational `TableProvider`, `ApexFederatedQuery.{execute_arrow,stream_arrow_ipc}` | Real federated analytical queries (`#731`). |

### 2.4 Non-Goals / Out-of-Scope

- No backward-compatibility alias shims for removed `vertebra.extensions.apex` or `@vertebra/client/apex` (`PY-07`).
- No new top-level `python/vertebra/` directories for optional addons (`wire` lives under `extensions/wire/`, `lake` under `db/lake/`, `snowflake` under `db/adapters/snowflake/`).
- No Rust `datafusion` crate dependency in root `Cargo.toml` (`ch16` uses the installed Python `datafusion` 55+ package + Arrow C Stream capsules).
- No Git tag creation or remote pushes during implementation unless explicitly requested.

### 2.5 Failure Modes & Invariants

- **Zero `PyInit__native` or `libpython` leaks**: Pure-Rust builds (`--no-default-features`) must link zero `libpython` symbols; companion crates linked as `rlib`s must never export duplicate `PyInit__native`.
- **Fail-closed security & upstream limits**: `PeerAuthPolicy::SameUid` (`0o700`/`0o600`) stays strict default; unauthorized UID/GID or mismatched shared secret fails immediately; unsupported strict-TLS / upstream-blocked hooks fail closed rather than silently downgrading.
- **Bounded memory on streaming paths**: `ArrowWireTranscoder`, `ArrowSlabRing`, BigQuery `read_table_stream`, Snowflake chunk downloads, `pgwire`, and Arrow Flight must bound in-flight batch buffers and propagate cancellation (`CancelHandle` / stream drop) without leaking SHM segments or temp files.
- **Clean-break wheel isolation**: `vertebra-core` must exclude `extensions/ords/`, `vertebra-server` must exclude `extensions/wire/` and `db/lake/`, and every companion wheel must carry only its own `_native.<ext>` + `_native.pyi`.

### 2.6 Alternatives Considered

- **Top-level `python/vertebra/wire/` and `python/vertebra/lake/` vs `extensions/wire/` and `db/lake/`**: Rejected new top-level namespaces because optional addons belong under existing domain roots (`extensions/` and `db/`) already governed by `vertebra-core` wheel rules.
- **Keeping PG codecs in `vertebra-postgres` vs lifting to `vertebra-db::postgres`**: Rejected depending on `vertebra-postgres` from `vertebra-wire` because it drags in client/dialer dependencies and requires gating 30+ files to prevent `PyInit__native` collisions; lifting shared codecs into `vertebra-db::postgres` keeps `vertebra-wire` lean.
- **20 single-issue PRs vs 16 grouped stacked PRs**: Merged 4 same-subsystem pairs (`#733+#736`, `#722+#723`, `#719+#732`, `#729+#730`) while keeping pure-Rust MSSQL (`#735`) and pure-Python CDC (`#734`) separate to avoid cross-language diff noise.

## 3. Documentation & OKF Knowledge Plan

Status: `[37/39 files documented]` (each owning chapter updates its corresponding user docs, skills, and OKF chapters in present tense before chapter review):

| Target File | Kind | Owning Chapter | Summary of Update |
| --- | --- | --- | --- |
| `AGENTS.md` | Agent Docs | `ch07`, `ch12`, `ch13` | Update PyO3 extension crate count and new companion crates (`wire`, `snowflake`, `lake`). |
| `.agents/bundles/index.md` | OKF | `ch07`, `ch13`, `ch15` | Register `wire-protocols.md`, `lakehouse.md`, and replace `oracle-apex.md` with `oracle-ords.md`. |
| `.agents/bundles/product/tech-stack.md` | OKF | `ch01`, `ch07`, `ch12`, `ch13` | Record upgraded package versions, optional `pyo3`, and 3 new companion crates (`wire`, `snowflake`, `lake`). |
| `.agents/bundles/knowledge/index.md` | OKF | `ch07`, `ch13`, `ch15` | Register `wire-protocols.md`, `lakehouse.md`, and replace `oracle-apex.md` with `oracle-ords.md`. |
| `.agents/bundles/knowledge/domains/index.md` | OKF | `ch07`, `ch13`, `ch15` | Update domain index entries for `wire-protocols.md`, `lakehouse.md`, and `oracle-ords.md`. |
| `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` | OKF | `ch02`, `ch09`, `ch11`, `ch12` | Document `ArrowStreamSource`, Arrow C Data Interface, MSSQL typed Arrow, Oracle updates, and Snowflake driver. |
| `.agents/bundles/knowledge/domains/data/database-driver-limitations.md` | OKF | `ch09`, `ch10`, `ch11` | Record MSSQL typed Arrow fix plus any post-upgrade Oracle/BigQuery Upstream Blocker Review Notes. |
| `.agents/bundles/knowledge/domains/data/broker-and-shm-leases.md` | OKF | `ch02`, `ch04` | Document OLAP broker parity (`bigquery`, `databricks`, `duckdb`), `PeerAuthPolicy`, `ArrowSlabRing`, and cross-process DBRPC. |
| `.agents/bundles/knowledge/domains/data/gcp-bigquery-and-spanner-drivers.md` | OKF | `ch10` | Document BigQuery `read_table_stream`, LZ4/ZSTD IPC, `DestinationTableRef`, `cancel_job`, `snapshot_time`, and gRPC `ca_pem`. |
| `.agents/bundles/knowledge/domains/data/lakehouse.md` | OKF (new) | `ch13` | Document `vertebra-lake` shared Parquet engine, Apache Iceberg, DuckLake SQL catalog, and DuckDB 2.0 interop. |
| `.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md` | OKF | `ch14`, `ch15`, `ch16` | Document `SQLCheckpointStore`, `ObjectStoreCheckpointStore`, `extensions/apex` -> `extensions/ords` citation updates, and DataFusion `ListingTable`/relational pushdown. |
| `.agents/bundles/knowledge/architecture/ipc/ring-buffers-and-shm.md` | OKF | `ch04` | Document `PeerAuthPolicy`, `ArrowSlabRing` spill fallback, and UDS `SCM_RIGHTS` DBRPC ring transport. |
| `.agents/bundles/knowledge/decisions/adr-010-direct-db-to-http-data-plane.md` | OKF | `ch03` | Update ADR-010 for streaming `ArrowWireTranscoder`, zero-copy `ArrowCursor`, and >64 MiB `VRE2` streaming. |
| `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md` | OKF | `ch05` | Document `lame_duck_duration`, configurable `TlsAcceptor` ALPN, streaming HTTP/2 pass-through, and `otel-otlp`. |
| `.agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md` | OKF | `ch05` | Document feature-gated pure-Rust `otel-otlp` span export and `W3cTraceContext` propagation. |
| `.agents/bundles/knowledge/domains/storage/object-storage.md` | OKF | `ch06` | Document S3 STS `session_token`, Azure User Delegation SAS, and OCI dynamic PARs. |
| `.agents/bundles/knowledge/domains/extensions/wire-protocols.md` | OKF (new) | `ch07`, `ch08` | Document `vertebra-wire` (`pgwire`, `delta-sharing`, `flight`) architecture, codecs, and Python bindings. |
| `.agents/bundles/knowledge/domains/extensions/oracle-ords.md` | OKF (rename) | `ch15` | Replace `oracle-apex.md` with clean-break `extensions.ords` (including `ords.apex`) and `@vertebra/client/ords`. |
| `.agents/bundles/knowledge/domains/extensions/codegen-grpc-apex-broker-limitations.md` | OKF | `ch15` | Replace stale `extensions/apex` paths and limitations with `extensions/ords`. |
| `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md` | OKF | `ch07`, `ch12`, `ch13`, `ch15` | Update 21-package companion wheel layout (`wire`, `snowflake`, `lake`) and `extensions/ords/` server split. |
| `.agents/bundles/knowledge/domains/frontend/bundler-and-client-sdk.md` | OKF | `ch15` | Replace `@vertebra/client/apex` bundler and SDK entries with `@vertebra/client/ords` and `@vertebra/client/ords/apex`. |
| `.agents/bundles/knowledge/domains/frontend/typescript-client-limitations.md` | OKF | `ch15` | Update TypeScript client limitations for `@vertebra/client/ords` and `@vertebra/client/ords/apex`. |
| `.agents/bundles/knowledge/patterns/typescript/client-and-adapter-subpaths.md` | OKF | `ch15` | Update TypeScript client subpath catalog for `@vertebra/client/ords` and `@vertebra/client/ords/apex`. |
| `.agents/skills/review-pyo3-bridge/SKILL.md` | Skill | `ch07`, `ch12`, `ch13` | Update PyO3 extension crate count (`17 -> 18 -> 19 -> 20`). |
| `.agents/skills/typescript-client/SKILL.md` | Skill | `ch15` | Update `@vertebra/client/ords` and `@vertebra/client/ords/apex` subpath references. |
| `.agents/skills/typescript-client/references/sdk-and-bundler.md` | Skill | `ch15` | Update bundler export map and subpath entries for `@vertebra/client/ords`. |
| `crates/vertebra-bigquery/README.md` | Crate Docs | `ch10` | Document streaming Storage Read, `DestinationTableRef`, `cancel_job`, `snapshot_time`, and gRPC `ca_pem`. |
| `zensical.toml` | Docs Nav | `ch07`, `ch13`, `ch15` | Register `wire-protocols.md`, `lakehouse.md`, and replace `apex.md` with `ords.md`. |
| `docs/usage/index.md` | User Docs | `ch07`, `ch13` | Link `wire-protocols.md` and `lakehouse.md` from usage index. |
| `docs/usage/server-and-workers.md` | User Docs | `ch05` | Document `VERTEBRA_LAME_DUCK_DURATION_MS`, streaming HTTP/2 pass-through, and `otel-otlp`. |
| `docs/usage/storage.md` | User Docs | `ch06` | Document S3 STS `session_token`, Azure User Delegation SAS, and dynamic OCI PARs. |
| `docs/usage/storage-auth-and-signing.md` | User Docs | `ch06` | Document enterprise cloud signing configuration and workload-identity flows. |
| `docs/usage/extensions.md` | User Docs | `ch15` | Replace `extensions.apex` usage guide references with `extensions.ords` and `extensions.ords.apex`. |
| `docs/usage/wire-protocols.md` | User Docs (new) | `ch07`, `ch08` | Cold-reader guide for PostgreSQL wire, Delta Sharing REST, and Arrow Flight SQL servers. |
| `docs/usage/lakehouse.md` | User Docs (new) | `ch13`, `ch16` | Cold-reader guide for Apache Iceberg, DuckLake, and DataFusion federated queries. |
| `docs/reference/extensions/index.md` | User Docs | `ch15` | Replace APEX extension listing with ORDS extension reference. |
| `docs/reference/extensions/ords.md` | User Docs (rename) | `ch15` | Replace `apex.md` with ORDS + APEX reference and server REST Data Source guide. |
| `docs/reference/typescript-client/index.md` | User Docs | `ch15` | Update `@vertebra/client/ords` and `@vertebra/client/ords/apex` subpath tables. |
| `docs/reference/typescript-client/agents-and-data.md` | User Docs | `ch15` | Update TypeScript ORDS/APEX data helper examples. |

## 4. Requirement-to-Task Traceability Matrix

| Req ID | Issue(s) | Chapter | Verification Strategy |
| --- | --- | --- | --- |
| `R01`, `R02` | Upgrades, `#718` | `ch01-optional-pyo3-and-upgrades` | Pure-Rust `cargo check --no-default-features` + `ldd`/`otool -L` zero-`libpython` integration binary + Python defaults |
| `R03`, `R04` | `#733`, `#736` | `ch02-arrow-stream-and-c-abi` | `ArrowStreamSource` + `FFI_ArrowArrayStream` cross-ABI round-trip + OLAP broker capsule unit/integration tests |
| `R05` | `#720` | `ch03-streaming-arrow-wire-vre2` | `ArrowWireTranscoder` format tests + zero-copy `ArrowCursor` + >100 MiB `Topology::Shm` streaming test |
| `R06` | `#725` | `ch04-ipc-cross-uid-slab-dbrpc` | `SO_PEERCRED` allow/deny + bounded `ArrowSlabRing` RSS + constrained `/dev/shm` spill + cross-process UDS DBRPC |
| `R07` | `#726` | `ch05-http-lame-duck-h2-otlp` | Lame-duck `/readyz` 503 vs `/healthz` 200 + bidi HTTP/2 gRPC streaming + local OTLP mock collector test |
| `R08` | `#724` | `ch06-storage-enterprise-signing` | SigV4 STS vectors + Azure UDK mock/signature tests + dynamic OCI PAR Cavage mock tests |
| `R09`, `R10` | `#722`, `#723` | `ch07-wire-pgwire-and-delta-sharing` | Loopback `pgwire` (`psql`/client/ODBC `VARCHAR(N)`) + Delta Sharing REST NDJSON + pure-Rust `--no-default-features` |
| `R11` | `#737` | `ch08-wire-arrow-flight-sql` | Pure-Rust `--features flight` + PyArrow Flight / Flight SQL round-trips over TLS and `h2c` |
| `R12`, `R13` | `#719`, `#732` | `ch09-oracle-ecid-describe-wallet` | Oracle `ecid` forwarding/reset + `Describe` parse-only + wallet/`proxy_user`/`session_timezone` + `LONG`/`CLOB` tests |
| `R14` | `#721` | `ch10-bigquery-streaming-jobs-cancel` | Bounded `read_table_stream` + LZ4/ZSTD IPC + `DestinationTableRef` + `cancel_job` + `snapshot_time` + gRPC `ca_pem` |
| `R15` | `#735` | `ch11-mssql-typed-arrow-export` | MSSQL `Decimal128(p,s)` / `Time64(ns)` / `FixedSizeBinary(16)` unit + `bulk_load.rs` round-trip tests |
| `R16` | `#727` | `ch12-snowflake-driver-and-wheel` | Pure-Rust `--no-default-features` + JWT/OAuth/SQL API v2/Arrow chunk mocks + SQLAlchemy/SQLSpec/registry tests |
| `R17` | `#728` | `ch13-lake-iceberg-and-ducklake` | Pure-Rust `--features iceberg,ducklake` + Iceberg REST/object-store + DuckLake SQLite/DuckDB 2.0 interop + projection |
| `R18` | `#734` | `ch14-cdc-durable-checkpoints` | Atomic SQL upsert/CAS (SQLite/DuckDB/Postgres/Oracle SQL) + `PutMode::Update` ETag CAS + crash-recovery tests |
| `R19`, `R20` | `#729`, `#730` | `ch15-ords-clean-break-and-api` | Clean-break rename grep + real `AsyncOraclePool` tests + JWKS + persistent offline sync + ORDS QBE/CRUD/Arrow + TS tests |
| `R21` | `#731` | `ch16-datafusion-federation` | Partitioned `ListingTable` + `vertebra-lake` scans + pushdown relational `TableProvider` + `ApexFederatedQuery` execution |

## 5. Implementation Plan

- [x] [b28f0f1] `ch01-optional-pyo3-and-upgrades` — Upgrade dependencies and make `pyo3` optional across all driver and storage crates (`chapters/ch01-optional-pyo3-and-upgrades/spec.md`)
- [x] [4ad1d21] `ch02-arrow-stream-and-c-abi` — Add `ArrowStreamSource`, Arrow C Data Interface, and OLAP broker capsule parity (`chapters/ch02-arrow-stream-and-c-abi/spec.md`)
- [x] [4f63977] `ch03-streaming-arrow-wire-vre2` — Lift streaming `ArrowWireTranscoder`, zero-copy `ArrowCursor`, and >64 MiB `VRE2` streaming (`chapters/ch03-streaming-arrow-wire-vre2/spec.md`)
- [x] [48de802] `ch04-ipc-cross-uid-slab-dbrpc` — Add cross-UID broker attach, `ArrowSlabRing` with spill fallback, and cross-process DBRPC (`chapters/ch04-ipc-cross-uid-slab-dbrpc/spec.md`)
- [x] [f5b9ec4] `ch05-http-lame-duck-h2-otlp` — Add HTTP lame-duck drain, streaming HTTP/2 gRPC pass-through, ALPN config, and Rust OTLP (`chapters/ch05-http-lame-duck-h2-otlp/spec.md`)
- [x] [d979a13] `ch06-storage-enterprise-signing` — Add S3 STS tokens, Azure User Delegation SAS, and dynamic OCI PAR creation (`chapters/ch06-storage-enterprise-signing/spec.md`)
- [x] [3d2bd9b] `ch07-wire-pgwire-and-delta-sharing` — Lift PG codecs to `vertebra-db` and add `vertebra-wire` (`pgwire` + `delta-sharing`) (`chapters/ch07-wire-pgwire-and-delta-sharing/spec.md`)
- [x] [75203c4] `ch08-wire-arrow-flight-sql` — Add Arrow Flight and Flight SQL server module to `vertebra-wire` over HTTP/2 (`chapters/ch08-wire-arrow-flight-sql/spec.md`)
- [x] [9ffab3f] `ch09-oracle-ecid-describe-wallet` — Forward Oracle ECID and add `Describe`, wallets/TLS, `proxy_user`, and `session_timezone` (`chapters/ch09-oracle-ecid-describe-wallet/spec.md`)
- [x] [182b1be] `ch10-bigquery-streaming-jobs-cancel` — Add BigQuery streaming Storage Read, LZ4/ZSTD IPC, `DestinationTableRef`, cancel, and TLS (`chapters/ch10-bigquery-streaming-jobs-cancel/spec.md`)
- [x] [dd33aae] `ch11-mssql-typed-arrow-export` — Export MSSQL `Decimal128`, `Time64(Nanosecond)`, and `FixedSizeBinary(16)` Arrow columns (`chapters/ch11-mssql-typed-arrow-export/spec.md`)
- [x] [6f2a8d3] `ch12-snowflake-driver-and-wheel` — Add pure-Rust `vertebra-snowflake` driver crate, Python wheel, and adapters (`chapters/ch12-snowflake-driver-and-wheel/spec.md`)
- [x] [e18e458] `ch13-lake-iceberg-and-ducklake` — Add pure-Rust `vertebra-lake` Apache Iceberg and DuckLake engine and wheel (`chapters/ch13-lake-iceberg-and-ducklake/spec.md`)
- [x] [b6340af] `ch14-cdc-durable-checkpoints` — Add durable `SQLCheckpointStore` and CAS `ObjectStoreCheckpointStore` for CDC (`chapters/ch14-cdc-durable-checkpoints/spec.md`)
- [x] [ae54633] `ch15-ords-clean-break-and-api` — Replace `extensions.apex` with `extensions.ords`, fix session scoping, and complete ORDS server/client (`chapters/ch15-ords-clean-break-and-api/spec.md`)
- [ ] `ch16-datafusion-federation` — Add DataFusion native object-store `ListingTable`, `vertebra-lake`, and relational pushdown providers (`chapters/ch16-datafusion-federation/spec.md`)

### Fast Chapter Recovery Checkpoint (`< 60s`)

Each chapter declares its own scoped `< 60s` check targeting only touched crates, Python files, or TypeScript suites:

```bash
cargo fmt --all -- --check && cargo clippy -p <touched-crate> --all-targets -- -D warnings && make review-check
```

Reserve slow release gates (full workspace tests, wheel isolation verification, and Docker conformance runs) for PR closeout and CI per [`knowledge/workflow.md`](../../knowledge/workflow.md).

## 6. Current State & Remaining Plan Snapshot

- **State**: `active` (`status: stable`, `plan_revision: 2`, `plan_commit: "9e85026a8"`, `last_verified_checkpoint: "75203c46c"`, `last_reviewed_chapter: ch08-wire-arrow-flight-sql`, `last_reviewed_commit: "75203c46c"`).
- **Progress**: `15/16` chapters completed (`ch01` `#718` at `b28f0f11b`, `ch02` `#733`/`#736` at `4ad1d2188`, `ch03` `#720` at `4f63977c1`, `ch04` `#725` at `48de80298`, `ch05` `#726` at `f5b9ec4d9`, `ch06` `#724` at `d979a1354`, `ch07` `#722`/`#723` at `3d2bd9b15`, `ch08` `#737` at `75203c46c`, `ch09` `#719`/`#732` at `9ffab3f05`, `ch10` `#721` at `182b1beef`, `ch11` `#735` at `dd33aaeda`, `ch12` `#727` at `6f2a8d320`, `ch13` `#728` at `e18e45802`, `ch14` `#734` at `b6340af54`, `ch15` `#729`/`#730` at `ae546338e`).
- **Active Chapter**: `ch16-datafusion-federation` (final stacked chapter in integration queue).

[^root-pyproject]: `pyproject.toml` — Root `vertebra-core` manifest, extras, and tool configuration.
[^server-pyproject]: `crates/vertebra-http/pyproject.toml` — `vertebra-server` package manifest and wheel include/exclude boundaries.
[^root-cargo]: `Cargo.toml` — Rust workspace members, Arrow 60.3.0 pins, and shared dependencies.
[^core-runtime]: `crates/vertebra-core/src/runtime.rs::RuntimeConfig` — Pure-Rust Tokio runtime holder under `feature = "runtime"`.
[^core-broker-attach]: `crates/vertebra-core/src/broker_attach/unix.rs::verify_peer_uid` — Unix UDS `SCM_RIGHTS` broker attachment and peer credential checks.
[^core-tiered-ring]: `crates/vertebra-core/src/transport/ring_pair/tiered.rs::TieredRingSet` — Tiered `VRE2` response rings and 64 MiB overflow limit.
[^db-arrow-ffi]: `crates/vertebra-db/src/arrow_ffi.rs::ArrowFfiInput` — Shared Arrow FFI input and IPC validation helpers.
[^db-arrow-shm]: `crates/vertebra-db/src/arrow_shm.rs::ThresholdArrowBatchWriter` — Shared-memory Arrow IPC writer and naming helpers.
[^db-connection]: `crates/vertebra-db/src/connection.rs::CancelHandle` — Shared transport connection and `CancelHandle` trait.
[^db-wire-encode]: `crates/vertebra-db/src/wire_encode.rs::RowWireEncoder` — Native JSON and MessagePack row encoder.
[^py-arrow-wire]: `crates/vertebra-py/src/db/arrow_wire.rs::ArrowRows` — Arrow batch wire encoder to lift into `vertebra-db`.
[^py-response]: `crates/vertebra-py/src/response.rs::snapshot_or_share` — Zero-copy response body sharing for `PyBytes` and `RawResponse`.
[^http-server]: `crates/vertebra-http/src/server.rs::ServerState` — HTTP server accept loop, `HealthEndpoint` wiring, and graceful drain.
[^http-response]: `crates/vertebra-http/src/response/mod.rs::dispatch_routed_request` — HTTP request dispatch and body collection seam.
[^storage-signing]: `crates/vertebra-storage/src/signing.rs::S3SignConfig` — Multicloud S3 SigV4, GCS V4, Azure SAS, and `HmacSigner` presigning.
[^storage-oci]: `crates/vertebra-storage/src/oci.rs::OciObjectStore` — Native OCI Object Storage client and Cavage HTTP signer.
[^pg-encoder]: `crates/vertebra-postgres/src/arrow/import/encoder.rs::BoundBatchEncoder` — Zero-allocation Arrow-to-PostgreSQL binary row encoder.
[^oracle-session]: `crates/vertebra-oracle/src/client/worker/session.rs::WorkerSession` — Oracle worker session attribute flushing and command loop.
[^bq-client]: `crates/vertebra-bigquery/src/client.rs::BigQueryClient` — BigQuery REST v2 and Storage Read/Write client.
[^mssql-arrow]: `crates/vertebra-mssql/src/arrow_export.rs::rows_to_record_batch` — MSSQL TDS-to-Arrow batch exporter.
[^py-apex-session]: `python/vertebra/extensions/apex/session.py::OracleSessionManager` — Current APEX/Oracle session manager replaced by `extensions.ords`.
[^py-datafusion]: `python/vertebra/db/adapters/datafusion/core.py::DataFusionCore` — DataFusion `SessionContext` builder and table registration.
[^py-cdc-stream]: `python/vertebra/db/driver/change_stream.py::BasePollingChangeStreamSource` — Polling change-stream base and in-memory CAS checkpoint store.
[^py-broker-engines]: `python/vertebra/extensions/broker/engines.py::BrokerEngineDiscovery` — `BrokerEngineCapsule` discovery table.
[^wheel-verify]: `tools/scripts/verify_wheels.py::COMPANION_SPECS` — Companion wheel isolation verifier and package registry.
[^extras-check]: `tools/scripts/check_extras.py` — AST optional-import and companion module extras parity validator.
