---
type: Concept
title: "Wire Protocols: PGWire v3.0 and Delta Sharing REST"
description: "Shared pure-Rust PostgreSQL codecs in vertebra-db, modular vertebra-wire crate implementing PGWire v3.0 and Delta Sharing REST servers, and Python facades under python/vertebra/extensions/wire/."
status: stable
tags:
  - domains
  - extensions
  - wire-protocols
  - pgwire
  - delta-sharing
  - arrow
generated:
  by: flow/0.30.1
  at: "2027-01-02T04:05:00Z"
verified:
  - by: agent:code-reviewer
    at: "2027-01-02T04:50:00Z"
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
  - id: wire-py-bridge
    resource: repo:crates/vertebra-wire/src/py.rs
    title: "Free-threaded PyO3 _native bridge for PGWireServerHandle and DeltaSharingServerHandle"
  - id: wire-py-facade
    resource: repo:python/vertebra/extensions/wire/__init__.py
    title: "Core-owned lazy Python facade for vertebra-core[wire]"
---

# Wire Protocols: PGWire v3.0 and Delta Sharing REST

<!-- truth: start -->
- **Shared PG Codecs (`crates/vertebra-db/src/postgres/`)**: Pure-Rust PostgreSQL codecs (`numeric`, `temporal`, OIDs, target-kind enums, epoch constants, decoupled `CodecContext`, `TypeCatalog` core, binary `COPY` `BoundBatchEncoder`, zero-allocation `BoundTextBatchEncoder`, unified mixed-format `PgDataRowEncoder`, and `arrow_field_to_pg_type` honoring bounded `VARCHAR(N)` `atttypmod = N + 4`) live in `vertebra-db` gated on `codecs-pg` and `arrow-ffi`, shared without client dialers or `PyInit__native` collisions.
- **Modular `crates/vertebra-wire` Crate**: `[lib] name = "_wire"` (`cdylib` + `rlib`) with features `default = ["pyo3", "pgwire"]`, `pgwire = ["vertebra-db/codecs-pg", "vertebra-db/arrow-ffi", ...]`, `delta-sharing = ["dep:vertebra-storage", ...]`, `pyo3`, and `extension-module`. Unconditional `vertebra-db` enables only `features = ["runtime"]`; `build.rs` gates `pyo3_build_config` on `CARGO_FEATURE_PYO3` and Unix link args on `CARGO_CFG_UNIX`.
- **PGWire v3.0 (`vertebra_wire::pgwire`)**: Demuxes `SSLRequest` (STARTTLS via configurable-ALPN `TlsAcceptor::from_config_with_alpn` with empty ALPN), `CancelRequest` (`DashMap<(i32, i32), Arc<ActiveCancelSlot>>` routing to `CancelHandle::cancel()`), and `StartupMessage` v3.0. Supports non-panicking RFC 5802/7677 `SCRAM-SHA-256` (constant-time `subtle::ConstantTimeEq`, iteration bounds `4_096..=1_000_000`), cleartext, and trust auth, plus simple and extended query (`Parse`/`Bind`/`Describe`/`Execute`/`Flush`/`Sync`/`Close`) portal cursors streaming `ArrowStreamSource` via `PgDataRowEncoder` with error-recovery skip until `Sync`.
- **Delta Sharing REST (`vertebra_wire::delta_sharing`)**: Feature-gated Hyper HTTP/1.1 + HTTP/2 server serving `/shares`, `/shares/{share}`, `/schemas`, `/tables`, `/all-tables`, `/version`, `/metadata`, and progressive NDJSON `/query` (`Delta-Table-Version`, `predicateHints`, `jsonPredicateHints`, `limitHint`, `version`, `timestamp`, `startingVersion`/`endingVersion` mutual exclusion).
- **Fail-Closed Auth & Multi-Cloud Presigning**: `DeltaSharingAuth` supports `Jwks(Arc<JwksVerifier>)` (`Ok(None) => Unauthenticated`), constant-time `StaticTokens`, expiry-checked `.share` `Profile`, and `Custom`. `PresignBackend` reuses `vertebra-storage` for S3 (including STS `session_token`), GCS, Azure Shared Key, Azure User Delegation SAS (`AzureUserDelegationCache`), OCI (`OciPresignConfig::{Static, Dynamic}`), and local `Hmac`.
- **Python Package & Companion Wheel**: `vertebra-core` owns `python/vertebra/extensions/wire/{__init__,pgwire,delta_sharing}.py` (frozen `msgspec.Struct` configs with redacted `__repr__`, PEP 562 `lazy_exports`), `vertebra-server` excludes `extensions/wire/**`, and companion wheel `vertebra-wire` (`vertebra-core[wire]`) ships `vertebra.extensions.wire._native` (`gil_used = false`, runtime label `"wire"` -> `vtb-wire`) plus `_native.pyi`.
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

## 4. Python Bindings & Wheel Ownership (`python/vertebra/extensions/wire/`)

[`crates/vertebra-wire/Cargo.toml`](../../../../../crates/vertebra-wire/Cargo.toml)[^wire-cargo], [`crates/vertebra-wire/src/py.rs`](../../../../../crates/vertebra-wire/src/py.rs)[^wire-py-bridge], and [`python/vertebra/extensions/wire/__init__.py`](../../../../../python/vertebra/extensions/wire/__init__.py)[^wire-py-facade] keep `vertebra.extensions.wire` importable under slim `vertebra-core` alone, raising `MissingDependencyError` referencing `vertebra-core[wire]` when `vertebra-wire` is absent. Both `PgWireServerHandle` and `DeltaSharingServerHandle` are immutable free-threaded PyO3 classes releasing the GIL via `py.detach(...)` on `start()` and `stop()`.

[^db-pg-arrow-encode]: `crates/vertebra-db/src/postgres/arrow_encode.rs::PgDataRowEncoder` — Unified mixed Binary/Text PGWire DataRow encoder and Arrow-to-PG type mapper.
[^wire-cargo]: `crates/vertebra-wire/Cargo.toml` — `vertebra-wire` modular Cargo features and dependency boundaries.
[^wire-pgwire-server]: `crates/vertebra-wire/src/pgwire/server.rs::PgWireServer` — PGWire v3.0 TCP/STARTTLS server and CancelRequest registry.
[^wire-pgwire-auth]: `crates/vertebra-wire/src/pgwire/auth.rs::ScramSha256Server` — Non-panicking RFC 5802/7677 SCRAM-SHA-256 server state machine.
[^wire-delta-server]: `crates/vertebra-wire/src/delta_sharing/server.rs::DeltaSharingServer` — Delta Sharing REST HTTP/1.1 + HTTP/2 server and streaming NDJSON `/query`.
[^wire-delta-presign]: `crates/vertebra-wire/src/delta_sharing/presign.rs::PresignBackend` — Multi-cloud S3, GCS, Azure, OCI, and HMAC presigning for Delta Sharing.
[^wire-py-bridge]: `crates/vertebra-wire/src/py.rs` — Free-threaded PyO3 `_native` bridge for `PgWireServerHandle` and `DeltaSharingServerHandle`.
[^wire-py-facade]: `python/vertebra/extensions/wire/__init__.py` — Core-owned lazy Python facade for `vertebra-core[wire]`.
