---
type: Task
id: "ch08:t01"
chapter_id: ch08-wire-arrow-flight-sql
title: "Add Feature-Gated Arrow Flight Core RPCs over HTTP/2"
description: "Wire arrow-flight and tonic server/router features behind Cargo feature flight in crates/vertebra-wire and implement all 9 core Arrow Flight RPCs over vertebra-http streaming HTTP/2 pass-through with bounded backpressure, TlsAcceptor/mTLS, JwksVerifier Bearer auth, and ArrowStreamSource."
status: stable
state: completed
priority: P2
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch07:t04"
read_set:
  - Cargo.toml
  - crates/vertebra-http/Cargo.toml
  - crates/vertebra-http/src/tls.rs
  - crates/vertebra-http/src/jwks.rs
  - crates/vertebra-http/src/grpc.rs
  - crates/vertebra-http/src/body.rs
  - crates/vertebra-http/src/response/mod.rs
  - crates/vertebra-http/src/server.rs
  - crates/vertebra-db/src/connection.rs
  - crates/vertebra-db/src/arrow_ffi.rs
files:
  - Cargo.toml
  - crates/vertebra-wire/Cargo.toml
  - crates/vertebra-wire/src/lib.rs
  - crates/vertebra-wire/src/flight/mod.rs
  - crates/vertebra-wire/src/flight/error.rs
  - crates/vertebra-wire/src/flight/auth.rs
  - crates/vertebra-wire/src/flight/traits.rs
  - crates/vertebra-wire/src/flight/stream.rs
  - crates/vertebra-wire/src/flight/service.rs
  - crates/vertebra-wire/src/flight/server.rs
tests:
  - crates/vertebra-wire/tests/flight_integration.rs
  - crates/vertebra-wire/src/flight/auth.rs
  - crates/vertebra-wire/src/flight/stream.rs
estimated_loc: 1200
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "75203c46c"
last_verified_commit: "75203c46c"
last_verified_at: "2027-01-02T17:04:00Z"
verification_evidence: "cargo check --offline -p vertebra-wire --no-default-features --features flight; cargo test --offline -p vertebra-wire --no-default-features --features flight (24/24 passed incl. loopback TLS/mTLS/JWKS/h2c/cancel)"
sources:
  - id: root-cargo
    resource: repo:Cargo.toml
    title: "Workspace Arrow pins and tonic/prost dependency declarations"
  - id: http-tls
    resource: repo:crates/vertebra-http/src/tls.rs::TlsAcceptor
    title: "rustls TLS and mTLS acceptor"
  - id: http-jwks
    resource: repo:crates/vertebra-http/src/jwks.rs::JwksVerifier
    title: "Bearer JWT JWKS verifier"
  - id: http-grpc
    resource: repo:crates/vertebra-http/src/grpc.rs::is_native_grpc_content_type
    title: "Native Hyper HTTP/2 gRPC helpers"
  - id: http-response
    resource: repo:crates/vertebra-http/src/response/mod.rs::handle_with_peer_shard
    title: "HTTP request dispatch and ch05 streaming H2 pass-through seam"
  - id: db-cancel
    resource: repo:crates/vertebra-db/src/connection.rs::CancelHandle
    title: "Thread-safe out-of-band query cancellation trait"
tags:
  - vertebra-wire
  - arrow-flight
  - http2
  - grpc
  - tls
  - jwks
---

# `ch08:t01` — Add Feature-Gated Arrow Flight Core RPCs over HTTP/2

## Objective & Scope Boundary

Add `arrow-flight` (matched to the workspace Arrow version upgraded in `ch01:t01`) and `tonic` `server`/`router` features to root `Cargo.toml` and `crates/vertebra-wire/Cargo.toml` behind Cargo feature `flight`.

Implement `vertebra_wire::flight` covering all 9 core Arrow Flight RPCs (`Handshake`, `ListFlights`, `GetFlightInfo`, `GetSchema`, `DoGet`, `DoPut`, `DoExchange`, `ListActions`, `DoAction`) routed over `vertebra-http`'s streaming HTTP/2 pass-through (`ch05`) with bounded backpressure, `TlsAcceptor`/mTLS, `JwksVerifier` Bearer auth, and `ArrowStreamSource` (`ch02`).

Out of scope: Flight SQL commands (`ch08:t02`), Python bindings (`ch08:t02`), and documentation updates (`ch08:t02`).

## Bounded Read Manifest

- `Cargo.toml` [^root-cargo]
- `crates/vertebra-http/Cargo.toml`, `crates/vertebra-http/src/{tls.rs,jwks.rs,grpc.rs,body.rs,response/mod.rs,server.rs}` [^http-tls][^http-jwks][^http-grpc][^http-response] (including `ch05`'s `ServerState::with_streaming_service`, `StreamingService`, `StreamingBody`, `StreamingRequestContext`, `ResponseBody::Boxed`, and `ServerState::with_tls_acceptor`)
- `crates/vertebra-db/src/{connection.rs,arrow_ffi.rs}` [^db-cancel] (including `ch02`'s `arrow_stream.rs`)
- Stacked `ch07` crate files: `crates/vertebra-wire/{Cargo.toml,src/lib.rs}`

## Symbol & Signature Contracts

Reference chapter [`spec.md`](../spec.md) §2.2 for Cargo feature flags, `FlightPrincipal`, `FlightAuthProvider`, `FlightBackend`, `FlightServerConfig`, and `FlightServer`.

- `Cargo.toml` & `crates/vertebra-wire/Cargo.toml`:
  - Pin `arrow-flight` in `[workspace.dependencies]` to the exact `arrow-array` / `arrow-ipc` / `arrow-schema` workspace version from `ch01:t01`, with `default-features = false, features = ["flight-sql"]`.
  - Add `tonic = { workspace = true, features = ["server", "router"], optional = true }`, `prost`, `prost-types`, `base64`, `arrow-ipc`, `arrow-flight`, and `"vertebra-db/arrow-ffi"` under `flight = ["dep:arrow-flight", "dep:arrow-ipc", "dep:tonic", "dep:prost", "dep:prost-types", "dep:hyper", "dep:hyper-util", "dep:http", "dep:http-body-util", "dep:base64", "vertebra-db/arrow-ffi"]` in `crates/vertebra-wire/Cargo.toml` without adding `server`/`router` to non-`flight` crates or pulling `codecs-pg`/`pyo3`.
  - Verify `Cargo.lock` resolves a single compatible `tonic` and `prost` version shared between `arrow-flight` and `vertebra-wire`.
- `crates/vertebra-wire/src/flight/auth.rs`:
  - `JwksFlightAuth`: reads `authorization` metadata (`Bearer <token>`), calls `JwksVerifier::verify_token_for_ingress(token)`, decodes base64url no-pad `verified.claims_header_value` via `base64::engine::general_purpose::URL_SAFE_NO_PAD` into UTF-8 JSON for `FlightPrincipal.claims_json` (failing closed with `tonic::Status::unauthenticated` if base64 decoding or UTF-8 validation fails), populates `FlightPrincipal { subject, claims_json, mtls_identity }`, and maps `JwksError` to `tonic::Status::unauthenticated(err.client_message())`.
  - Extracts optional `ClientIdentity` forwarded from `StreamingRequestContext.peer_identity` (`Option<Arc<ClientIdentity>>`) attached to HTTP request extensions by `ch05:t02`.
- `crates/vertebra-wire/src/flight/stream.rs`:
  - `arrow_stream_to_flight_data(source: Box<dyn ArrowStreamSource>, buffer_batches: usize, max_message_bytes: usize) -> Pin<Box<dyn Stream<Item = Result<FlightData, tonic::Status>> + Send>>`: spawns a bounded producer over `mpsc::channel(buffer_batches)` using `arrow_flight::encode::FlightDataEncoderBuilder`, emits schema `FlightData` first, yields batch chunks respecting `max_message_bytes`, pauses polling when the channel is full (HTTP/2 backpressure), and invokes `CancelHandle::cancel()` on early receiver drop.
  - `flight_data_to_batch_channel(input: Streaming<FlightData>, buffer_batches: usize) -> (SchemaRef, mpsc::Receiver<Result<RecordBatch, FlightError>>)` using `arrow_flight::decode::FlightRecordBatchStream` for `DoPut`.
- `crates/vertebra-wire/src/flight/service.rs`:
  - `VertebraFlightService<B: FlightBackend>` implementing `arrow_flight::flight_service_server::FlightService` for all 9 RPCs: `handshake`, `list_flights`, `get_flight_info`, `get_schema`, `do_get`, `do_put`, `do_exchange`, `list_actions`, `do_action`.
  - Applies `FlightAuthProvider::authenticate` on every RPC (except `handshake`, which delegates token issuance/validation to the auth/backend hook) and enforces `max_decoding_message_size` / `max_encoding_message_size`.
- `crates/vertebra-wire/src/flight/server.rs`:
  - `FlightServer::bind(config, service)` builds a `vertebra_http::config::ServerConfig` with `jwks: None` (so `vertebra-http` never intercepts missing Bearer headers with HTTP `401 JSON`, letting `FlightAuthProvider` return gRPC `Status::unauthenticated` and allowing unauthenticated `Handshake` RPCs) and `enable_h2c_prior_knowledge: config.enable_h2c`.
  - Registers a `StreamingService` adapter wrapping `FlightServiceServer::new(service)` via `ServerState::with_streaming_service("/arrow.flight.protocol.FlightService", ...)`: receives `Request<StreamingBody>` directly (converting `StreamingBody` to `tonic`'s request body without `collect_request_body`), propagates `StreamingRequestContext.peer_identity` into `tonic::Request` extensions, and adapts `tonic`'s `!Sync` response body into `ResponseBody::Boxed` via `vertebra_http::body::boxed_body` (`UnsyncBoxBody<Bytes, BoxError>`), streaming HTTP/2 `DATA` + `HEADERS` trailers (`grpc-status`, `grpc-message`).
  - Applies TLS via `ServerState::with_tls_acceptor(acceptor)` when `config.tls` is `Some` (or `ServerConfig.tls` with `TlsConfig { alpn_protocols: Some(vec![b"h2".to_vec()]), .. }` when constructed from files), supporting optional mTLS and `h2`-only ALPN.

## Edge Cases & Error Semantics

- Backpressure under slow consumer: `DoGet` MUST NOT pull unbounded batches ahead of the HTTP/2 send window; filling `mpsc::channel(stream_buffer_batches)` suspends upstream `ArrowStreamSource::poll_next_batch` until frames drain.
- Early client disconnect (`RST_STREAM` / dropped future): dropping the `DoGet` output stream triggers `CancelHandle::cancel()` on the active `ArrowStreamSource` and terminates the producer task promptly without panicking.
- Oversized IPC frames: reject incoming `DoPut`/`DoExchange` frames exceeding `max_decoding_message_size` with `Status::resource_exhausted` and prevent outbound `DoGet` chunks from exceeding `max_encoding_message_size`.
- Authentication failures: underlying `vertebra-http` `ServerConfig.jwks` is always `None` so missing/invalid `authorization` metadata returns gRPC `Status::unauthenticated` (never HTTP `401 JSON`) before `FlightBackend` executes while permitting unauthenticated `Handshake` RPCs; mTLS `ClientAuthMode::Required` rejects connections without a valid client certificate during TLS handshake.
- Plaintext safety: when `tls` is configured and `enable_h2c` is false, reject non-TLS traffic; when `tls` is `None` and `enable_h2c` is false, fail config validation cleanly with `FlightError::InvalidConfig`.

## Public-Seam Test Blueprint

- Unit tests in `crates/vertebra-wire/src/flight/auth.rs`:
  - `JwksFlightAuth` valid RS256/ES256 Bearer token (asserting `FlightPrincipal.claims_json` is valid decoded JSON rather than raw base64url), expired/tampered token (`UNAUTHENTICATED`), missing header (`UNAUTHENTICATED`), and mTLS `ClientIdentity` propagation from `StreamingRequestContext.peer_identity`.
- Unit tests in `crates/vertebra-wire/src/flight/stream.rs`:
  - Multi-batch `ArrowStreamSource -> FlightData` round-trip, bounded backpressure test (assert producer pauses after `buffer_batches` until consumer advances), and early receiver drop asserting `CancelHandle::cancel()` invocation count == 1.
- Loopback integration tests in `crates/vertebra-wire/tests/flight_integration.rs`:
  - Stand up `FlightServer` with an in-memory `FlightBackend` and exercise all 9 RPCs (`Handshake`, `ListFlights`, `GetFlightInfo`, `GetSchema`, `DoGet`, `DoPut`, `DoExchange`, `ListActions`, `DoAction`) using `arrow_flight::FlightClient` over both `h2c` and TLS (`h2`) with mTLS and `JwksVerifier` Bearer auth.
  - Assert pure-Rust compilation (`cargo check -p vertebra-wire --no-default-features --features flight`) links zero `libpython` symbols.

## Verification

```bash
cargo check -p vertebra-wire --no-default-features --features flight && cargo test -p vertebra-wire --no-default-features --features flight --test flight_integration
```

## Acceptance Criteria

- `crates/vertebra-wire` compiles cleanly under `--no-default-features --features flight` with zero `pyo3`, `pgwire`, or `delta-sharing` dependencies and a single aligned `tonic` version in `Cargo.lock`.
- All 9 Arrow Flight RPCs pass end-to-end over `ch05`'s `ServerState::with_streaming_service` / `StreamingService` / `StreamingBody` / `StreamingRequestContext` / `ResponseBody::Boxed` / `ServerState::with_tls_acceptor` on both TLS (`h2` + mTLS) and `h2c`.
- `DoGet` streams from `ArrowStreamSource` with bounded channel backpressure and cancels via `CancelHandle` when clients disconnect early.
- Underlying `ServerConfig.jwks` stays `None`; `JwksFlightAuth` decodes base64url `VerifiedJwtIngress.claims_header_value` into JSON for `FlightPrincipal.claims_json`, returns gRPC `Status::unauthenticated` on missing/invalid credentials while allowing unauthenticated `Handshake`, and propagates mTLS `ClientIdentity`.

## Notes & Discoveries

- `FlightServer::bind` binds directly to `ch05:t01` (`ServerState::with_tls_acceptor`, `TlsConfig.alpn_protocols`) and `ch05:t02` (`ServerState::with_streaming_service`, `StreamingService`, `StreamingBody`, `StreamingRequestContext`, `ResponseBody::Boxed` backed by `UnsyncBoxBody<Bytes, BoxError>`), avoiding duplicate Hyper H2 connection loops and supporting `!Sync` `tonic::body::Body` directly.
- `arrow-flight` pins a specific `tonic` version matching its Arrow release; verify `Cargo.lock` after `ch01:t01` upgrades to avoid duplicate `tonic` versions in the graph.

[^root-cargo]: `Cargo.toml` — Workspace Arrow pins and `tonic`/`prost` dependency declarations.
[^http-tls]: `crates/vertebra-http/src/tls.rs::TlsAcceptor` — `rustls` TLS and mTLS acceptor.
[^http-jwks]: `crates/vertebra-http/src/jwks.rs::JwksVerifier` — Bearer JWT JWKS verifier.
[^http-grpc]: `crates/vertebra-http/src/grpc.rs::is_native_grpc_content_type` — Native Hyper HTTP/2 gRPC helpers.
[^http-response]: `crates/vertebra-http/src/response/mod.rs::handle_with_peer_shard` — HTTP request dispatch and `ch05` streaming H2 pass-through seam.
[^db-cancel]: `crates/vertebra-db/src/connection.rs::CancelHandle` — Thread-safe out-of-band query cancellation trait.
