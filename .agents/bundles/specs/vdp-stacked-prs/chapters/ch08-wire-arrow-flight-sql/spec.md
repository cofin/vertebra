---
type: Spec
flow_id: vdp-stacked-prs
parent_flow: vdp-stacked-prs
chapter_id: ch08-wire-arrow-flight-sql
title: "Arrow Flight and Flight SQL Server in vertebra-wire"
description: "Add Cargo-feature-gated Arrow Flight and Flight SQL servers to crates/vertebra-wire over vertebra-http streaming HTTP/2 pass-through, with TLS/mTLS, JWKS Bearer auth, ArrowStreamSource streaming, Python wiring, interop tests, and docs."
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters:
  - ch05-http-lame-duck-h2-otlp
  - ch07-wire-pgwire-and-delta-sharing
replan_trigger: null
plan_revision: 2
plan_commit: "9e85026a8"
current_task: null
last_verified_checkpoint: "75203c46c"
last_reviewed_commit: "75203c46c"
generated:
  by: "flow/0.30.1"
  at: "2027-01-01T22:30:00Z"
verified:
  - by: "agent:code-reviewer"
    at: "2027-01-02T17:04:00Z"
    commit: "75203c46c"
  - by: "agent:spec-reviewer"
    at: "2027-01-01T23:21:01Z"
    commit: "9e85026a8"
sources:
  - id: root-cargo
    resource: repo:Cargo.toml
    title: "Workspace Arrow pins and tonic/prost dependency declarations"
  - id: http-grpc
    resource: repo:crates/vertebra-http/src/grpc.rs::is_native_grpc_content_type
    title: "Native Hyper HTTP/2 gRPC framing and trailer helpers"
  - id: http-body
    resource: repo:crates/vertebra-http/src/body.rs::FrameReceiver
    title: "Streaming HTTP response body adapter"
  - id: http-response
    resource: repo:crates/vertebra-http/src/response/mod.rs::handle_with_peer_shard
    title: "HTTP request dispatch and ch05 streaming H2 pass-through seam"
  - id: http-server
    resource: repo:crates/vertebra-http/src/server.rs::StaticAssetMount
    title: "Hyper HTTP/2 server accept loop and graceful drain"
  - id: http-tls
    resource: repo:crates/vertebra-http/src/tls.rs::TlsAcceptor
    title: "rustls TLS and mTLS acceptor with peer identity extraction"
  - id: http-jwks
    resource: repo:crates/vertebra-http/src/jwks.rs::JwksVerifier
    title: "Bearer JWT JWKS verifier reused for Flight metadata auth"
  - id: db-cancel
    resource: repo:crates/vertebra-db/src/connection.rs::CancelHandle
    title: "Thread-safe query cancellation handle paired with ArrowStreamSource"
  - id: wheel-verify
    resource: repo:tools/scripts/verify_wheels.py::COMPANION_SPECS
    title: "Companion wheel export and isolation registry"
  - id: makefile
    resource: repo:Makefile
    title: "Canonical Rust lint and test feature lists"
tags:
  - wire-protocols
  - arrow-flight
  - flight-sql
  - grpc
  - http2
  - arrow
---

# Arrow Flight and Flight SQL Server in `vertebra-wire`

<!-- truth: start -->
- Resolves issue `#737` by adding Cargo-feature-gated `vertebra_wire::flight` (`feature = "flight"`, enabling `vertebra-db/arrow-ffi`) to `crates/vertebra-wire`.
- Adds workspace `arrow-flight` (matched to the workspace Arrow version resolved in `ch01:t01`) and `tonic` `server`/`router` features behind `feature = "flight"`, keeping non-`flight` builds lean and pure-Rust `--no-default-features --features flight` free of `libpython`.
- Implements all 9 core Arrow Flight RPCs (`Handshake`, `ListFlights`, `GetFlightInfo`, `GetSchema`, `DoGet`, `DoPut`, `DoExchange`, `ListActions`, `DoAction`) over `vertebra-http` concrete `ch05` hooks (`ServerState::with_streaming_service`, `StreamingService`, `StreamingBody`, `StreamingRequestContext`, `ResponseBody::Boxed`, and `ServerState::with_tls_acceptor` / `TlsConfig` with `alpn_protocols = Some(vec![b"h2".to_vec()])`), setting `ServerConfig.jwks = None` so `FlightAuthProvider` owns gRPC auth (`Status::unauthenticated` + unauthenticated `Handshake`) and decoding base64url `VerifiedJwtIngress.claims_header_value` into `FlightPrincipal.claims_json`.
- Implements all 7 Flight SQL commands (`CommandStatementQuery`, `CommandPreparedStatementQuery`, `CommandGetCatalogs`, `CommandGetDbSchemas`, `CommandGetTables`, `CommandGetTableTypes`, `CommandGetSqlInfo`) behind a pluggable `FlightSqlService` trait with bounded prepared-statement handle tracking.
- Exposes Python `FlightServer` and `FlightSqlServer` wiring in `python/vertebra/extensions/wire/`, adds `FlightServerHandle`/`FlightSqlServerHandle` to `_IMMUTABLE_PYCLASSES`, enables `"flight"` in `crates/vertebra-wire/pyproject.toml` and `vertebra-wire/flight` in `Makefile` `lint-rs`/`rs-test`, verifies pure-Rust plus PyArrow Flight and ADBC Flight SQL TLS/`h2c` round-trips, and updates `wire-protocols.md` docs.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

High-throughput analytical clients (PyArrow Flight, DuckDB, BI tools, and ADBC Flight SQL drivers) stream multi-gigabyte Arrow batches directly over HTTP/2 gRPC without row-oriented serialization overhead.

This chapter stacks on `ch05` (streaming HTTP/2 pass-through) and `ch07` (`crates/vertebra-wire` and `python/vertebra/extensions/wire/`) to add an optional Cargo feature `flight` implementing Arrow Flight and Flight SQL servers backed by `ArrowStreamSource`, `TlsAcceptor`/mTLS, and `JwksVerifier`.

### 1.2 Upstream Dependencies & Chapter Stacking

- **`ch01-optional-pyo3-and-upgrades`**: Upgrades workspace `arrow-*` and `tonic`/`prost` versions so `arrow-flight` aligns on a single Arrow and `tonic` major version.
- **`ch02-arrow-stream-and-c-abi`**: Supplies `vertebra_db::ArrowStreamSource` and `CancelHandle` consumed directly by `DoGet` and Flight SQL query streams.
- **`ch05-http-lame-duck-h2-otlp`**: Adds the Rust-level streaming HTTP/2 request-body and boxed `ResponseBody` pass-through hook in `vertebra-http`, bypassing full-body `collect()` for streaming gRPC / `tonic` routes.
- **`ch07-wire-pgwire-and-delta-sharing`**: Scaffolds `crates/vertebra-wire`, `python/vertebra/extensions/wire/`, wheel manifests, and `wire-protocols.md`.

### 1.3 Scoped Codebase Analysis

| Component | Scoped Existing Sources | Reuse & Boundary Decision |
| --- | --- | --- |
| Arrow Flight & Tonic | `Cargo.toml` (`arrow-*`, `tonic`, `prost`, `prost-types`) [^root-cargo] | Add `arrow-flight` matching workspace Arrow version and opt-in `tonic` `server`/`router` features strictly behind `crates/vertebra-wire`'s `flight` feature (enabling `vertebra-db/arrow-ffi`). |
| Streaming HTTP/2 & TLS | `crates/vertebra-http/src/{server.rs,response/mod.rs,body.rs,grpc.rs,tls.rs}` [^http-server][^http-response][^http-body][^http-grpc][^http-tls] | Host `FlightServiceServer` directly on `ch05`'s `ServerState::with_streaming_service`, `StreamingService`, `StreamingBody`, `StreamingRequestContext`, `ResponseBody::Boxed`, and `ServerState::with_tls_acceptor` / `TlsConfig` (`alpn_protocols = Some(vec![b"h2".to_vec()])`), optional mTLS, and cleartext `h2c` prior knowledge. |
| Auth & Identity | `crates/vertebra-http/src/{jwks.rs::JwksVerifier,tls.rs::TlsAcceptor}` [^http-jwks][^http-tls] | Set `ServerConfig.jwks = None` on the underlying `vertebra-http` server so `FlightAuthProvider` owns gRPC auth (`Status::unauthenticated` and unauthenticated `Handshake`), decoding base64url `VerifiedJwtIngress.claims_header_value` into `FlightPrincipal.claims_json` and reading `peer_identity` from `StreamingRequestContext`. |
| Stream Cancellation | `crates/vertebra-db/src/connection.rs::CancelHandle` [^db-cancel] | Propagate client stream disconnects and HTTP/2 `RST_STREAM` directly into `ArrowStreamSource::cancel_handle()`. |
| Packaging & CI | `tools/scripts/verify_wheels.py::COMPANION_SPECS` [^wheel-verify], `Makefile` [^makefile] | Register `FlightServerHandle`/`FlightSqlServerHandle` in `COMPANION_SPECS["wire"]`, `release.yaml`, and `_IMMUTABLE_PYCLASSES`, and add `vertebra-wire/flight` to `Makefile` `lint-rs`/`rs-test`. |

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Functional Requirements

- **R11-Core (`#737`)**: Add `arrow-flight` (matched to workspace Arrow version) and `tonic` `server`/`router` features behind Cargo feature `flight` in `crates/vertebra-wire`; implement all 9 Arrow Flight RPCs (`Handshake`, `ListFlights`, `GetFlightInfo`, `GetSchema`, `DoGet`, `DoPut`, `DoExchange`, `ListActions`, `DoAction`) over `vertebra-http`'s streaming HTTP/2 pass-through (`ch05`) with bounded channel backpressure, `TlsAcceptor`/mTLS, `JwksVerifier` Bearer auth, and `ArrowStreamSource` (`ch02`).
- **R11-SQL (`#737`)**: Implement all 7 Flight SQL commands (`CommandStatementQuery`, `CommandPreparedStatementQuery`, `CommandGetCatalogs`, `CommandGetDbSchemas`, `CommandGetTables`, `CommandGetTableTypes`, `CommandGetSqlInfo`) backed by a pluggable `FlightSqlService` trait.
- **R11-Py & Interop (`#737`)**: Expose Python server wiring in `python/vertebra/extensions/wire/`, enable `flight` in `vertebra-wire` wheel builds, verify pure-Rust `--no-default-features --features flight` plus PyArrow Flight and ADBC Flight SQL TLS/`h2c` integration round-trips, and update OKF and user docs.

### 2.2 Concrete Rust & Python Contracts

#### Cargo Feature & Dependency Wiring (`Cargo.toml`, `crates/vertebra-wire/Cargo.toml`, `Makefile`)
- Root `Cargo.toml`: add `arrow-flight = { version = "=<workspace-arrow-version>", default-features = false, features = ["flight-sql"] }` matching the upgraded workspace `arrow-array`/`arrow-ipc`/`arrow-schema` version from `ch01:t01`.
- `crates/vertebra-wire/Cargo.toml`: add optional `arrow-flight`, `arrow-ipc`, `prost`, `prost-types`, `base64`, and `tonic = { workspace = true, features = ["server", "router"], optional = true }` gated under:
  - `flight = ["dep:arrow-flight", "dep:arrow-ipc", "dep:tonic", "dep:prost", "dep:prost-types", "dep:hyper", "dep:hyper-util", "dep:http", "dep:http-body-util", "dep:base64", "vertebra-db/arrow-ffi"]`
- `crates/vertebra-wire/pyproject.toml`: update `[tool.maturin] features = ["extension-module", "pgwire", "delta-sharing", "flight"]` in `ch08:t02`.
- `Makefile`: add `vertebra-wire/flight` to `lint-rs` (`_lint-fix` + `lint-rs`) and `rs-test` (`rust_test_run_nextest` + `rust_test_run_cargo`, plus `rs-coverage`) `--features` lists in `ch08:t02`.

#### Core Arrow Flight Traits & Server (`vertebra_wire::flight`)
- `FlightPrincipal { subject: Option<String>, claims_json: Option<String>, mtls_identity: Option<ClientIdentity> }`.
- `FlightAuthProvider` (`Send + Sync`): `authenticate(&self, metadata: &tonic::metadata::MetadataMap, peer_identity: Option<&ClientIdentity>) -> BoxFuture<'_, Result<FlightPrincipal, tonic::Status>>` plus built-in `JwksFlightAuth(Arc<JwksVerifier>)` and `AllowAnonymousFlightAuth`. `JwksFlightAuth` decodes base64url no-pad `VerifiedJwtIngress.claims_header_value` into UTF-8 JSON before populating `FlightPrincipal.claims_json` (failing closed with `Status::unauthenticated` on invalid base64 or UTF-8).
- `FlightBackend` (`Send + Sync`): async methods for `handshake`, `list_flights`, `get_flight_info`, `get_schema`, `do_get -> Box<dyn ArrowStreamSource>`, `do_put` (receiving bounded `mpsc::Receiver<Result<RecordBatch, FlightError>>`), `do_exchange` (full-duplex bounded `FlightData` streams), `list_actions`, and `do_action`.
- `FlightServerConfig { bind: SocketAddr, tls: Option<TlsAcceptor>, enable_h2c: bool, max_decoding_message_size: usize, max_encoding_message_size: usize, stream_buffer_batches: usize, max_connections: usize }`.
- `FlightServer`: mounts `FlightServiceServer<VertebraFlightService>` onto `vertebra-http` via `ch05:t02`'s concrete symbols:
  - `ServerState::with_streaming_service("/arrow.flight.protocol.FlightService", Arc::new(FlightStreamingService { ... }))` implementing `StreamingService` over `Request<StreamingBody>` and returning `ResponseBody::Boxed` (`boxed_body` over `UnsyncBoxBody<Bytes, BoxError>`), with zero full-body `collect()` buffering.
  - Reads `peer_identity: Option<Arc<ClientIdentity>>` from `StreamingRequestContext` in `req.extensions()` and attaches it to the `tonic::Request` extensions for `FlightAuthProvider`.
  - Sets `ServerConfig.jwks = None` on the underlying `vertebra-http` server so `FlightAuthProvider` owns gRPC authentication (`Status::unauthenticated` and unauthenticated `Handshake` RPCs).
  - Applies TLS via `ServerState::with_tls_acceptor(acceptor)` when `FlightServerConfig.tls` is `Some` (or `ServerConfig.tls` with `TlsConfig { alpn_protocols: Some(vec![b"h2".to_vec()]), .. }`), plus `enable_h2c_prior_knowledge = config.enable_h2c` for cleartext `h2c`.

#### Flight SQL Service Trait (`vertebra_wire::flight::sql`)
- `FlightSqlService` (`Send + Sync`): pluggable trait exposing:
  - `execute_statement_info(&self, principal, query) -> FlightInfo` and `execute_statement_stream(&self, principal, ticket) -> Box<dyn ArrowStreamSource>` (`CommandStatementQuery`),
  - `create_prepared_statement(&self, principal, query) -> PreparedStatementInfo`, `bind_prepared_statement(&self, principal, handle, params: RecordBatch)`, `execute_prepared_info`, `execute_prepared_stream`, `close_prepared_statement` (`CommandPreparedStatementQuery`),
  - `list_catalogs(&self, principal) -> Box<dyn ArrowStreamSource>` (`CommandGetCatalogs`),
  - `list_db_schemas(&self, principal, catalog: Option<&str>, schema_filter: Option<&str>) -> Box<dyn ArrowStreamSource>` (`CommandGetDbSchemas`),
  - `list_tables(&self, principal, filter: GetTablesFilter) -> Box<dyn ArrowStreamSource>` (`CommandGetTables`),
  - `list_table_types(&self, principal) -> Box<dyn ArrowStreamSource>` (`CommandGetTableTypes`),
  - `sql_info(&self, principal, info_codes: &[u32]) -> SqlInfoData` (`CommandGetSqlInfo`).
- `PreparedStatementRegistry`: bounded `DashMap` enforcing `max_prepared_statements` and `prepared_statement_ttl` with random opaque handles (`getrandom`) so stale or forged handles fail with `Status::not_found`.

#### Python Wiring (`python/vertebra/extensions/wire/flight.py`)
- `FlightConfig`, `FlightServer`, and `FlightSqlServer` facades backed by `FlightServerHandle` and `FlightSqlServerHandle` in `vertebra.extensions.wire._native` (registered in `_IMMUTABLE_PYCLASSES` in `tests/unit/test_freethreaded_gil.py`, `COMPANION_SPECS["wire"]`, and `release.yaml`), accepting Python callbacks returning Arrow C Streams (`__arrow_c_stream__`) / PyArrow `RecordBatchReader` and releasing the GIL via `py.detach(...)` on all network/await operations.

### 2.3 Non-Goals / Out-of-Scope

- No SQL parser or query planner inside `vertebra-wire`; SQL interpretation stays inside `FlightSqlService` implementations.
- No HTTP/3 QUIC transport for Flight (Arrow Flight specifies HTTP/2 gRPC over TLS `h2` or `h2c`).
- No mandatory hard dependency on `adbc-driver-flightsql` in `pyproject.toml`; ADBC client interop tests run automatically when installed (`pytest.importorskip`), while Rust `FlightSqlServiceClient` and `pyarrow.flight` tests execute unconditionally in CI.

### 2.4 Failure Modes & Invariants

- **Zero full-body buffering**: Streaming `DoGet`, `DoPut`, and `DoExchange` payloads MUST bypass `vertebra-http` body `collect()` via `ch05`'s streaming HTTP/2 pass-through hook so memory remains bounded by `stream_buffer_batches` (`default = 4`) regardless of result size.
- **Cancellation propagation**: Early client disconnect, `RST_STREAM`, or server shutdown drops the `DoGet` stream guard and invokes `CancelHandle::cancel()` on the active `ArrowStreamSource` without leaking Tokio tasks.
- **Strict message and handle bounds**: Enforce `max_decoding_message_size` / `max_encoding_message_size` (default `16 MiB`) and `max_prepared_statements` (default `4_096`) to prevent OOM DoS from oversized IPC frames or leaked prepared handles.
- **Fail-closed auth & TLS**: Missing/invalid `Bearer` JWT or failed mTLS verification returns `Status::unauthenticated` before invoking `FlightBackend` or `FlightSqlService`; `h2c` stays opt-in when TLS is configured.
- **Pure-Rust isolation**: `cargo check -p vertebra-wire --no-default-features --features flight` links zero `libpython`, zero `pgwire`, and zero `delta-sharing` symbols.

## 3. Documentation & OKF Knowledge Plan

Status: `[2/2 files documented]`

| Target File | Kind | Owning Task | Update Summary |
| --- | --- | --- | --- |
| `.agents/bundles/knowledge/domains/extensions/wire-protocols.md` | OKF | `ch08:t02` | Add Arrow Flight & Flight SQL architecture, HTTP/2 pass-through contract, auth/TLS wiring, and Python handles. |
| `docs/usage/wire-protocols.md` | User Docs | `ch08:t02` | Add Arrow Flight and Flight SQL server setup plus PyArrow Flight and ADBC Flight SQL client examples (TLS and `h2c`). |

## 4. Requirement-to-Task Traceability Matrix

| Req ID | Issue | Task ID | Verification Strategy |
| --- | --- | --- | --- |
| `R11-Core` | `#737` | `ch08:t01` | Pure-Rust `--no-default-features --features flight` integration tests covering all 9 Flight RPCs over TLS (`h2`) and `h2c`, mTLS, JWKS auth, backpressure, and `CancelHandle` drop propagation. |
| `R11-SQL`, `R11-Py` | `#737` | `ch08:t02` | Pure-Rust `FlightSqlServiceClient` tests for all 7 Flight SQL commands + Python `pyarrow.flight` (and optional `adbc_driver_flightsql`) TLS & `h2c` integration suite + `stubtest`, `test_freethreaded_gil.py`, and OKF/doc sync. |

## 5. Implementation Plan

- [x] [75203c4] `ch08:t01` — Add `arrow-flight` and `tonic` `server`/`router` behind feature `flight` and implement core Arrow Flight RPCs over `vertebra-http` streaming HTTP/2 pass-through ([`tasks/t01-arrow-flight-core-rpcs-and-h2-bridge.md`](tasks/t01-arrow-flight-core-rpcs-and-h2-bridge.md))
- [x] [75203c4] `ch08:t02` — Implement Flight SQL commands, Python server wiring, PyArrow/ADBC TLS & `h2c` integration tests, and docs ([`tasks/t02-flight-sql-python-bindings-and-docs.md`](tasks/t02-flight-sql-python-bindings-and-docs.md))

### Build Pre-Step (After Rust Changes)

```bash
uv run --no-sync maturin develop --uv -m crates/vertebra-wire/Cargo.toml
```

### Fast Chapter Check (`< 60s`)

```bash
cargo test -p vertebra-wire --no-default-features --features flight && uv run --no-sync python -m mypy.stubtest vertebra.extensions.wire._native && uv run --no-sync pytest tests/unit/extensions/test_wire_flight.py tests/unit/test_freethreaded_gil.py -q --tb=short && uv run --no-sync ruff check python/vertebra/extensions/wire tests/unit/extensions/test_wire_flight.py && make review-check
```

Reserve slow release verification—including `make wire-wheel-check`, full `make test`, and full `make docs`—for PR closeout and CI.

## 6. Current State & Remaining Plan Snapshot

- **State**: `completed` (`status: stable`, `plan_revision: 2`, `plan_commit: "9e85026a8"`, `last_verified_checkpoint: "75203c46c"`, `last_reviewed_commit: "75203c46c"`).
- **Progress**: `2/2` tasks completed (`ch08:t01` and `ch08:t02` at `75203c46c`).
- **Remaining Plan**: None.

[^root-cargo]: `Cargo.toml` — Workspace Arrow pins and `tonic`/`prost` dependency declarations.
[^http-grpc]: `crates/vertebra-http/src/grpc.rs::is_native_grpc_content_type` — Native Hyper HTTP/2 gRPC framing and trailer helpers.
[^http-body]: `crates/vertebra-http/src/body.rs::FrameReceiver` — Streaming HTTP response body adapter.
[^http-response]: `crates/vertebra-http/src/response/mod.rs::handle_with_peer_shard` — HTTP request dispatch and `ch05` streaming H2 pass-through seam.
[^http-server]: `crates/vertebra-http/src/server.rs::StaticAssetMount` — Hyper HTTP/2 server accept loop and graceful drain.
[^http-tls]: `crates/vertebra-http/src/tls.rs::TlsAcceptor` — `rustls` TLS and mTLS acceptor with peer identity extraction.
[^http-jwks]: `crates/vertebra-http/src/jwks.rs::JwksVerifier` — Bearer JWT JWKS verifier reused for Flight metadata auth.
[^db-cancel]: `crates/vertebra-db/src/connection.rs::CancelHandle` — Thread-safe query cancellation handle paired with `ArrowStreamSource`.
[^wheel-verify]: `tools/scripts/verify_wheels.py::COMPANION_SPECS` — Companion wheel export and isolation registry.
[^makefile]: `Makefile` — Canonical Rust lint and test feature lists.
