---
type: Concept
title: "Wire Protocols: PGWire v3.0, Delta Sharing REST, and Arrow Flight / Flight SQL"
description: "Shared pure-Rust PostgreSQL codecs in vertebra-db, modular vertebra-wire crate implementing PGWire v3.0, Delta Sharing REST, and Arrow Flight / Flight SQL servers over vertebra-http streaming HTTP/2, and Python facades under python/vertebra/extensions/wire/."
status: stable
tags:
  - domains
  - extensions
  - wire-protocols
  - pgwire
  - delta-sharing
  - arrow-flight
  - flight-sql
  - arrow
generated:
  by: flow/0.30.1
  at: "2027-01-02T05:15:00Z"
verified:
  - by: agent:code-reviewer
    at: "2027-01-02T05:25:00Z"
    commit: "3d2bd9b15"
sources:
  - id: db-pg-arrow-encode
    resource: repo:crates/vertebra-db/src/postgres/arrow_encode.rs::PgDataRowEncoder
    title: "Unified mixed Binary/Text PGWire DataRow encoder and Arrow-to-PG type mapper"
  - id: wire-cargo
    resource: repo:crates/vertebra-wire/Cargo.toml
    title: "vertebra-wire modular Cargo features and dependency boundaries"
  - id: wire-pgwire-server
    resource: repo:crates/vertebra-wire/src/pgwire/server.rs::PgWireServer
    title: "PGWire v3.0 TCP/STARTTLS server and CancelRequest registry"
  - id: wire-pgwire-auth
    resource: repo:crates/vertebra-wire/src/pgwire/auth.rs::ScramSha256Server
    title: "Non-panicking RFC 5802/7677 SCRAM-SHA-256 server state machine"
  - id: wire-delta-server
    resource: repo:crates/vertebra-wire/src/delta_sharing/server.rs::DeltaSharingServer
    title: "Delta Sharing REST HTTP/1.1 + HTTP/2 server and streaming NDJSON /query"
  - id: wire-delta-presign
    resource: repo:crates/vertebra-wire/src/delta_sharing/presign.rs::PresignBackend
    title: "Multi-cloud S3, GCS, Azure, OCI, and HMAC presigning for Delta Sharing"
  - id: wire-flight-server
    resource: repo:crates/vertebra-wire/src/flight/server.rs::FlightServer
    title: "Arrow Flight HTTP/2 server mounted on vertebra-http streaming pass-through"
  - id: wire-flight-sql
    resource: repo:crates/vertebra-wire/src/flight/sql.rs::VertebraFlightSqlAdapter
    title: "Flight SQL command adapter and bounded PreparedStatementRegistry"
  - id: wire-py-bridge
    resource: repo:crates/vertebra-wire/src/py.rs
    title: "Free-threaded PyO3 _native bridge for wire protocol server handles"
  - id: wire-py-facade
    resource: repo:python/vertebra/extensions/wire/__init__.py
    title: "Core-owned lazy Python facade for vertebra-core[wire]"
---

# Wire Protocols: PGWire v3.0, Delta Sharing REST, and Arrow Flight / Flight SQL

<!-- truth: start -->
- **Shared PG Codecs (`crates/vertebra-db/src/postgres/`)**: Pure-Rust PostgreSQL codecs (`numeric`, `temporal`, OIDs, target-kind enums, epoch constants, decoupled `CodecContext`, `TypeCatalog` core, binary `COPY` `BoundBatchEncoder`, zero-allocation `BoundTextBatchEncoder`, unified mixed-format `PgDataRowEncoder`, and `arrow_field_to_pg_type` honoring bounded `VARCHAR(N)` `atttypmod = N + 4`) live in `vertebra-db` gated on `codecs-pg` and `arrow-ffi`, shared without client dialers or `PyInit__native` collisions.
- **Modular `crates/vertebra-wire` Crate**: `[lib] name = "_wire"` (`cdylib` + `rlib`) with features `default = ["pyo3", "pgwire"]`, `pgwire = ["vertebra-db/codecs-pg", "vertebra-db/arrow-ffi", ...]`, `delta-sharing = ["dep:vertebra-storage", ...]`, `flight = ["dep:arrow-flight", "dep:tonic", "vertebra-db/arrow-ffi", ...]`, `pyo3`, and `extension-module`. Pure-Rust `--no-default-features --features flight` links zero `pyo3`, `pgwire`, `delta-sharing`, or `libpython` symbols; `build.rs` gates `pyo3_build_config` on `CARGO_FEATURE_PYO3` and Unix link args on `CARGO_CFG_UNIX`.
- **PGWire v3.0 (`vertebra_wire::pgwire`)**: Demuxes `SSLRequest` (STARTTLS via configurable-ALPN `TlsAcceptor::from_config_with_alpn` with empty ALPN), `CancelRequest` (`DashMap<(i32, i32), Arc<ActiveCancelSlot>>` routing to `CancelHandle::cancel()`), and `StartupMessage` v3.0. Supports non-panicking RFC 5802/7677 `SCRAM-SHA-256` (constant-time `subtle::ConstantTimeEq`, iteration bounds `4_096..=1_000_000`), cleartext, and trust auth, plus simple and extended query (`Parse`/`Bind`/`Describe`/`Execute`/`Flush`/`Sync`/`Close`) portal cursors streaming `ArrowStreamSource` via `PgDataRowEncoder` with error-recovery skip until `Sync`.
- **Delta Sharing REST (`vertebra_wire::delta_sharing`)**: Feature-gated Hyper HTTP/1.1 + HTTP/2 server serving `/shares`, `/shares/{share}`, `/schemas`, `/tables`, `/all-tables`, `/version`, `/metadata`, and progressive NDJSON `/query` (`Delta-Table-Version`, `predicateHints`, `jsonPredicateHints`, `limitHint`, `version`, `timestamp`, `startingVersion`/`endingVersion` mutual exclusion).
- **Arrow Flight & Flight SQL (`vertebra_wire::flight`)**: Feature-gated (`flight`) gRPC HTTP/2 server hosting `FlightServiceServer` directly on `vertebra-http` via `ServerState::with_streaming_service("/arrow.flight.protocol.FlightService", ...)`, `StreamingService`, `StreamingBody`, `StreamingRequestContext` (`peer_identity` forwarded to `tonic::Request` extensions), `ResponseBody::Boxed`, `ServerState::with_tls_acceptor` (`h2` ALPN + optional mTLS), `enable_h2c_prior_knowledge`, and `ServerConfig.jwks = None` so `FlightAuthProvider` (`JwksFlightAuth` decoding base64url claims JSON / `AllowAnonymousFlightAuth`) owns gRPC auth (`Status::unauthenticated` + unauthenticated `Handshake`). Covers all 9 core Flight RPCs (`FlightBackend`) and all 7 Flight SQL commands (`FlightSqlService` + `VertebraFlightSqlAdapter`) with bounded `mpsc` backpressure (`stream_buffer_batches = 4`), drop-driven `CancelHandle::cancel()` propagation, `16 MiB` message caps, and principal-scoped TTL-bounded `PreparedStatementRegistry` (`max_prepared_statements = 4_096`).
- **Python Package & Companion Wheel**: `vertebra-core` owns `python/vertebra/extensions/wire/{__init__,pgwire,delta_sharing,flight}.py` (frozen `msgspec.Struct` configs with redacted `__repr__`, PEP 562 `lazy_exports`), `vertebra-server` excludes `extensions/wire/**`, and companion wheel `vertebra-wire` (`vertebra-core[wire]`) ships `vertebra.extensions.wire._native` (`gil_used = false`, runtime label `"wire"` -> `vtb-wire`) exporting `PgWireServerHandle`, `DeltaSharingServerHandle`, `FlightServerHandle`, and `FlightSqlServerHandle` plus `_native.pyi`.
<!-- truth: end -->

## 1. Shared PostgreSQL Codecs (`vertebra-db::postgres`)

[`PgDataRowEncoder`](../../../../../crates/vertebra-db/src/postgres/arrow_encode.rs)[^db-pg-arrow-encode] binds an Arrow `RecordBatch` once alongside per-column wire formats (`Format::Text` / `Format::Binary`), emitting complete PGWire `DataRow` (`'D'`) frames directly into `&mut BytesMut` for all-Text, all-Binary, and mixed-format portals. `arrow_field_to_pg_type` maps Arrow `Field` metadata (`postgres.oid`, `postgres.typmod`, `vertebra.pg.max_length`, `max_length`) to exact `(oid, typlen, typmod)` descriptors, advertising bounded `VARCHAR(N)` as `(1043, -1, N + 4)` for ODBC/JDBC clients.

## 2. PGWire v3.0 Server (`vertebra_wire::pgwire`)

- **Pluggable Traits**: Implement `AuthProvider`, `CatalogProvider` (or `DefaultCatalogProvider`), and `QueryExecutor` returning `PgQueryOutcome::{Rows, CommandComplete, Empty}` backed by `vertebra_db::ArrowStreamSource` [^wire-pgwire-server].
- **Startup & Security**: [`ScramSha256Server`](../../../../../crates/vertebra-wire/src/pgwire/auth.rs)[^wire-pgwire-auth] validates GS2 headers (`n,,` / `y,,`), rejects channel-binding `p=` on unbound SCRAM, checks PBKDF2 iterations within `4_096..=1_000_000`, and compares recovered `StoredKey` in constant time without panicking on malformed frames. `require_tls = true` rejects plaintext startups with SQLSTATE `28000`, and repeated `SSLRequest` after TLS upgrade fails with `08P01`.
- **Extended Query Portals**: Named cursors enforce `42P03` (`duplicate_cursor`) until closed; `Execute(portal, max_rows > 0)` suspends with `PortalSuspended('s')` and resumes across batches; any error enters `in_error_skip` until `Sync('S')` emits `ReadyForQuery`. Dropping a connection or receiving a matching `CancelRequest` signals the active `CancelHandle` and evicts the registry entry.

## 3. Delta Sharing REST Server (`vertebra_wire::delta_sharing`)

- **Endpoints & Streaming**: [`DeltaSharingServer`](../../../../../crates/vertebra-wire/src/delta_sharing/server.rs)[^wire-delta-server] validates `presign_ttl_secs` (`1..=604_800`), enforces `max_request_body_bytes` (`413 Payload Too Large`), strictly percent-decodes path segments (rejecting NULs, `/`, `\`, `.`, and `..` with `400`), and streams `/query` NDJSON (`protocol`, `metaData`, and presigned `file` lines with `expirationTimestamp` in epoch milliseconds) via bounded `FrameReceiver` channels.
- **Presigning**: [`PresignBackend`](../../../../../crates/vertebra-wire/src/delta_sharing/presign.rs)[^wire-delta-presign] supports `S3`, `Gcs`, `Azure`, `AzureUserDelegation`, `Oci(OciPresignConfig::{Static, Dynamic})`, and `Hmac`, redacting credentials in `Debug` output and sanitizing error messages.

## 4. Arrow Flight and Flight SQL Server (`vertebra_wire::flight`)

- **Streaming HTTP/2 Pass-Through**: [`FlightServer`](../../../../../crates/vertebra-wire/src/flight/server.rs)[^wire-flight-server] mounts `FlightServiceServer` onto `vertebra-http` via `ServerState::with_streaming_service("/arrow.flight.protocol.FlightService", ...)` without collecting full request or response bodies. `FlightServerConfig` validates that either `tls` (`TlsAcceptor` with `h2` ALPN and optional mTLS) or `enable_h2c` is configured, enforces `16 MiB` default encode/decode message ceilings, and keeps `ServerConfig.jwks = None` so `FlightAuthProvider` returns gRPC `Status::unauthenticated` while permitting unauthenticated `Handshake` RPCs.
- **Backpressure & Cancellation**: `arrow_stream_to_flight_data` reserves bounded `mpsc::channel(stream_buffer_batches)` slots before polling upstream `ArrowStreamSource` batches and wraps the output stream in a drop guard that invokes `CancelHandle::cancel()` promptly on client disconnect, HTTP/2 `RST_STREAM`, or server shutdown.
- **Flight SQL Commands & Prepared Statements**: [`VertebraFlightSqlAdapter`](../../../../../crates/vertebra-wire/src/flight/sql.rs)[^wire-flight-sql] implements `CommandStatementQuery`, `CommandPreparedStatementQuery` (`CreatePreparedStatement`, `DoPut` parameter binding, `GetFlightInfo`, `DoGet`, `ClosePreparedStatement`), `CommandGetCatalogs`, `CommandGetDbSchemas`, `CommandGetTables` (honoring `include_schema`), `CommandGetTableTypes`, and `CommandGetSqlInfo` over a pluggable `FlightSqlService` trait. `PreparedStatementRegistry` issues 256-bit `getrandom` opaque handles bounded by `max_prepared_statements` (`4_096`) and TTL (`1_800s`), failing closed with `Status::not_found` on forged/expired handles and `Status::permission_denied` on cross-principal access.

## 5. Python Bindings & Wheel Ownership (`python/vertebra/extensions/wire/`)

[`crates/vertebra-wire/Cargo.toml`](../../../../../crates/vertebra-wire/Cargo.toml)[^wire-cargo], [`crates/vertebra-wire/src/py.rs`](../../../../../crates/vertebra-wire/src/py.rs)[^wire-py-bridge], and [`python/vertebra/extensions/wire/__init__.py`](../../../../../python/vertebra/extensions/wire/__init__.py)[^wire-py-facade] keep `vertebra.extensions.wire` importable under slim `vertebra-core` alone, raising `MissingDependencyError` referencing `vertebra-core[wire]` when `vertebra-wire` is absent. `PgWireServerHandle`, `DeltaSharingServerHandle`, `FlightServerHandle`, and `FlightSqlServerHandle` are immutable free-threaded PyO3 classes releasing the GIL via `py.detach(...)` on construction, `start()`, and `stop()`, with non-blocking `Drop` and zero-copy Arrow C Stream (`__arrow_c_stream__`) ingestion for Flight callbacks.

[^db-pg-arrow-encode]: `crates/vertebra-db/src/postgres/arrow_encode.rs::PgDataRowEncoder` — Unified mixed Binary/Text PGWire DataRow encoder and Arrow-to-PG type mapper.
[^wire-cargo]: `crates/vertebra-wire/Cargo.toml` — `vertebra-wire` modular Cargo features and dependency boundaries.
[^wire-pgwire-server]: `crates/vertebra-wire/src/pgwire/server.rs::PgWireServer` — PGWire v3.0 TCP/STARTTLS server and CancelRequest registry.
[^wire-pgwire-auth]: `crates/vertebra-wire/src/pgwire/auth.rs::ScramSha256Server` — Non-panicking RFC 5802/7677 SCRAM-SHA-256 server state machine.
[^wire-delta-server]: `crates/vertebra-wire/src/delta_sharing/server.rs::DeltaSharingServer` — Delta Sharing REST HTTP/1.1 + HTTP/2 server and streaming NDJSON `/query`.
[^wire-delta-presign]: `crates/vertebra-wire/src/delta_sharing/presign.rs::PresignBackend` — Multi-cloud S3, GCS, Azure, OCI, and HMAC presigning for Delta Sharing.
[^wire-flight-server]: `crates/vertebra-wire/src/flight/server.rs::FlightServer` — Arrow Flight HTTP/2 server mounted on `vertebra-http` streaming pass-through.
[^wire-flight-sql]: `crates/vertebra-wire/src/flight/sql.rs::VertebraFlightSqlAdapter` — Flight SQL command adapter and bounded `PreparedStatementRegistry`.
[^wire-py-bridge]: `crates/vertebra-wire/src/py.rs` — Free-threaded PyO3 `_native` bridge for wire protocol server handles.
[^wire-py-facade]: `python/vertebra/extensions/wire/__init__.py` — Core-owned lazy Python facade for `vertebra-core[wire]`.
