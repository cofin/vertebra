---
type: Task
id: "ch07:t02"
chapter_id: ch07-wire-pgwire-and-delta-sharing
title: "Scaffold vertebra-wire Crate and Implement PGWire v3 Server"
description: "Create crates/vertebra-wire with modular features and implement vertebra_wire::pgwire covering SSLRequest/CancelRequest/Startup v3.0 demuxing, non-panicking SCRAM-SHA-256 auth, simple and extended query portals streaming ArrowStreamSource, and pluggable catalog/executor traits."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch07:t01"
read_set:
  - Cargo.toml
  - crates/vertebra-db/Cargo.toml
  - crates/vertebra-db/src/connection.rs
  - crates/vertebra-http/Cargo.toml
  - crates/vertebra-http/src/tls.rs
  - crates/vertebra-http/src/config/mod.rs
  - crates/vertebra-postgres/src/auth.rs
  - crates/vertebra-postgres/src/protocol.rs
  - crates/vertebra-bundler/build.rs
files:
  - crates/vertebra-wire/Cargo.toml
  - crates/vertebra-wire/build.rs
  - crates/vertebra-wire/src/lib.rs
  - crates/vertebra-wire/src/pgwire/mod.rs
  - crates/vertebra-wire/src/pgwire/error.rs
  - crates/vertebra-wire/src/pgwire/protocol.rs
  - crates/vertebra-wire/src/pgwire/auth.rs
  - crates/vertebra-wire/src/pgwire/traits.rs
  - crates/vertebra-wire/src/pgwire/session.rs
  - crates/vertebra-wire/src/pgwire/server.rs
tests:
  - crates/vertebra-wire/tests/pgwire_integration.rs
  - crates/vertebra-wire/src/pgwire/auth.rs
  - crates/vertebra-wire/src/pgwire/protocol.rs
estimated_loc: 1500
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T03:30:00Z"
commit: "3d2bd9b15"
last_verified_at: "2027-01-02T04:50:00Z"
last_verified_commit: "3d2bd9b15"
verification_evidence: "Scaffolded crates/vertebra-wire and implemented PGWire v3.0 server with bounded framing, startup timeouts, STARTTLS ALPN=[], SCRAM-SHA-256 anti-enumeration, portal streaming, and race-free CancelRequest routing; verified via zero-libpython --no-default-features --features pgwire build, clippy, and 9/9 unsandboxed pgwire_integration tests (including tokio-postgres SCRAM/STARTTLS/CancelRequest)."
sources:
  - id: root-cargo
    resource: repo:Cargo.toml
    title: "Rust workspace members and shared crate pins"
  - id: http-cargo
    resource: repo:crates/vertebra-http/Cargo.toml
    title: "vertebra-http optional TLS feature and Python-free rlib setup"
  - id: http-tls
    resource: repo:crates/vertebra-http/src/tls.rs::TlsAcceptor
    title: "rustls TLS acceptor reused by pgwire"
  - id: db-cancel
    resource: repo:crates/vertebra-db/src/connection.rs::CancelHandle
    title: "Thread-safe out-of-band query cancellation trait"
  - id: pg-auth
    resource: repo:crates/vertebra-postgres/src/auth.rs::Authentication
    title: "PostgreSQL SCRAM-SHA-256 client auth reference"
  - id: bundler-build
    resource: repo:crates/vertebra-bundler/build.rs
    title: "Companion crate build.rs rpath pattern"
tags:
  - vertebra-wire
  - pgwire
  - scram-sha-256
  - arrow-stream
  - tls
---

# `ch07:t02` — Scaffold `vertebra-wire` Crate and Implement PGWire v3 Server

## Objective & Scope Boundary

Scaffold `crates/vertebra-wire` as a modular companion crate (`default = ["pyo3", "pgwire"]`, features `pgwire`, `delta-sharing`, `pyo3`, `extension-module`) depending on `vertebra-http` (`default-features = false, features = ["tls"]`), `vertebra-db`, and optional `vertebra-storage` (`default-features = false`).

Implement `vertebra_wire::pgwire` supporting PostgreSQL Protocol v3.0 startup demuxing (`SSLRequest`, `CancelRequest`, `StartupMessage`), TLS upgrade via configurable-ALPN `TlsAcceptor`, production non-panicking `SCRAM-SHA-256` / cleartext / trust authentication, simple and extended query (`Parse`/`Bind`/`Describe`/`Execute`/`Flush`/`Sync`/`Close`) portal and cursor streaming over `ArrowStreamSource`, `CancelRequest` routing, and pluggable `CatalogProvider` and `QueryExecutor` traits.

Out of scope: Delta Sharing REST server (`ch07:t03`), Python PyO3 module and packaging manifests (`ch07:t04`), and Arrow Flight (`ch08`).

## Bounded Read Manifest

- `Cargo.toml` [^root-cargo]
- `crates/vertebra-db/Cargo.toml`, `crates/vertebra-db/src/connection.rs` [^db-cancel]
- `crates/vertebra-http/Cargo.toml` [^http-cargo], `crates/vertebra-http/src/tls.rs` [^http-tls], `crates/vertebra-http/src/config/mod.rs`
- `crates/vertebra-postgres/src/{auth.rs,protocol.rs}` [^pg-auth]
- `crates/vertebra-bundler/build.rs` [^bundler-build]

## Symbol & Signature Contracts

Reference chapter [`spec.md`](../spec.md) §2.2 for `crates/vertebra-wire/Cargo.toml` features and `AuthProvider`, `CatalogProvider`, `QueryExecutor`, `PgQueryOutcome`, and `PgWireServer`.

- `crates/vertebra-wire/Cargo.toml`:
  - Depend unconditionally on `vertebra-db = { path = "../vertebra-db", default-features = false, features = ["runtime"] }` (do NOT enable `codecs-pg`, `arrow-ffi`, or `transport` unconditionally).
  - Enable `vertebra-db/codecs-pg` and `vertebra-db/arrow-ffi` only under `pgwire = ["vertebra-db/codecs-pg", "vertebra-db/arrow-ffi"]` and `vertebra-db/pyo3` only under `pyo3 = ["dep:pyo3", "vertebra-core/pyo3", "vertebra-db/pyo3"]`.
- `crates/vertebra-wire/build.rs`:
  - Emit `cargo:rerun-if-env-changed=PYO3_PYTHON` and `cargo::rustc-check-cfg=cfg(Py_GIL_DISABLED)`.
  - Gate all `pyo3_build_config` calls (`use_pyo3_cfgs()`, `lib_dir()` rpath) on `std::env::var_os("CARGO_FEATURE_PYO3").is_some()` and gate Unix rpath/link args on `std::env::var_os("CARGO_CFG_UNIX").is_some()` (never host `#[cfg(unix)]`) so `--no-default-features` links zero `libpython` and cross-compilation to Windows never emits `-Wl,-rpath`.
- `crates/vertebra-wire/src/pgwire/protocol.rs`:
  - Startup reader parsing length-prefixed startup packets (`8..=max_startup_bytes`): `StartupPacket::SslRequest` (`80877103`), `StartupPacket::CancelRequest { backend_pid: i32, secret_key: i32 }` (`80877102`), `StartupPacket::Startup { user, database, params }` (`196608`).
  - Frontend frame reader enforcing `max_message_bytes` (default `16 MiB`) and backend frame writers emitting `Authentication*`, `BackendKeyData`, `ParameterStatus`, `ReadyForQuery`, `ParseComplete`, `BindComplete`, `CloseComplete`, `ParameterDescription`, `RowDescription`, `NoData`, `DataRow`, `PortalSuspended`, `CommandComplete`, `EmptyQueryResponse`, `ErrorResponse`, and `NoticeResponse`.
- `crates/vertebra-wire/src/pgwire/auth.rs`:
  - `StoredScramCredentials { salt: Vec<u8>, iterations: u32, stored_key: [u8; 32], server_key: [u8; 32] }` plus `StoredScramCredentials::from_password(password: &str, iterations: u32)` using `aws-lc-rs::pbkdf2::PBKDF2_HMAC_SHA256` and `getrandom`.
  - Server-side `ScramSha256Server` state machine validating `client-first-message` (`n,,` / `y,,` GS2 header, non-empty client nonce), generating a 24-byte CSPRNG server nonce suffix, constructing `server-first-message`, validating `client-final-message` channel-binding and nonce, deriving `ClientKey = ClientSignature XOR ClientProof`, checking `SHA256(ClientKey) == StoredKey` via `subtle::ConstantTimeEq`, and returning `server-final-message` (`v=<base64 ServerSignature>`).
- `crates/vertebra-wire/src/pgwire/session.rs`:
  - Per-connection state storing `statements: HashMap<String, PreparedPlan>`, `portals: HashMap<String, ActivePortal>`, `tx_status: u8`, `in_error_skip: bool`, and `active_cancel: Arc<Mutex<Option<Arc<dyn CancelHandle>>>>`.
  - `ActivePortal` retains a `Box<dyn ArrowStreamSource>`, current `RecordBatch` cursor index, per-column `Vec<Format>` (`Format::Text` / `Format::Binary`), and `PgDataRowEncoder` so `Execute(portal, max_rows > 0)` emits up to `max_rows` `DataRow` frames (including mixed binary/text columns on the same portal) and `PortalSuspended('s')`, then resumes cleanly on the next `Execute`.
  - `RowDescription` uses `vertebra_db::postgres::arrow_field_to_pg_type` so bounded `VARCHAR(N)` Arrow fields advertise exact `(oid = 1043, typlen = -1, typmod = N + 4)` on the wire.
- `crates/vertebra-wire/src/pgwire/server.rs`:
  - `PgWireConfig { bind: SocketAddr, tls: Option<TlsAcceptor>, require_tls: bool, max_connections: usize, max_message_bytes: usize, default_batch_rows: usize }`.
  - Uses `ch05`'s configurable-ALPN `TlsAcceptor` (`alpn_protocols = []` for STARTTLS `SSLRequest` upgrade so standard `libpq`/`tokio-postgres` TLS handshakes succeed without ALPN mismatch).
  - Maintains `DashMap<(i32, i32), Arc<ActiveCancelSlot>>` so `CancelRequest` on a fresh TCP connection signals the active `CancelHandle::cancel()` and closes immediately without authentication.

## Edge Cases & Error Semantics

- `SSLRequest` handling: when `tls` is `Some`, reply `b"S"` and immediately perform `TlsAcceptor::accept(stream)` before reading the encrypted `StartupMessage`; when `tls` is `None`, reply `b"N"` and reject with `ErrorResponse` (`28000`) if `require_tls == true`. Reject repeated `SSLRequest` after TLS upgrade with protocol error `08P01`.
- Extended query error recovery: any error during `Parse`, `Bind`, `Describe`, or `Execute` emits `ErrorResponse`, sets `in_error_skip = true`, and discards subsequent messages until `Sync('S')` resets state and emits `ReadyForQuery`.
- Portal overwrite and `Close`: binding an unnamed portal replaces any previous unnamed portal and drops its `ArrowStreamSource`; attempting to overwrite a named portal without `Close('P')` returns `42P03` (`duplicate_cursor`); `Close('S', name)` / `Close('P', name)` emits `CloseComplete('3')` even when the target does not exist (matching PostgreSQL spec).
- SCRAM hardening: reject iteration counts `< 4_096` or `> 1_000_000`, reject empty or non-ASCII nonces, reject channel-binding `p=` when unbound, and never panic on malformed base64 or missing attributes (`28P01`).
- `CancelRequest` security: silently close TCP connections presenting unknown `(backend_pid, secret_key)` pairs without leaking active session IDs; generate `secret_key` via `getrandom`.
- Clean shutdown and drop: dropping a client connection cancels any active portal's `CancelHandle` and removes the session from the cancel registry.

## Public-Seam Test Blueprint

- Unit tests in `crates/vertebra-wire/src/pgwire/auth.rs`:
  - RFC 7677 SCRAM-SHA-256 vector verification, bad password rejection, wrong nonce/proof/GS2 header rejection, fuzz-like malformed payload inputs confirming zero panics.
- Unit tests in `crates/vertebra-wire/src/pgwire/protocol.rs`:
  - Startup packet demux (`SSLRequest`, `CancelRequest`, `StartupMessage`, unknown protocol version rejection), frame length bounds, `RowDescription` encoding with bounded `VARCHAR(32)` (`typmod = 36`).
- Loopback integration tests in `crates/vertebra-wire/tests/pgwire_integration.rs`:
  - Connect with a real PostgreSQL protocol client (such as `tokio-postgres` dev-dependency) over plaintext and TLS (`SSLRequest` -> `'S'`) with `SCRAM-SHA-256` and cleartext auth.
  - Execute simple query (`Format::Text`) and extended query (`Parse`/`Bind`/`Describe`/`Execute` in `Format::Binary` and mixed formats) over multi-batch `ArrowStreamSource` results including `VARCHAR(N)` `atttypmod` inspection (`row_desc.type_modifier() == N + 4`).
  - Verify `max_rows` portal suspension (`PortalSuspended` -> resume -> `CommandComplete`), extended-query error recovery until `Sync`, and out-of-band `CancelRequest` triggering `CancelHandle::cancel()`.
  - Verify pure-Rust build `--no-default-features --features pgwire` links zero `libpython` symbols.

## Verification

```bash
cargo check -p vertebra-wire --no-default-features --features pgwire && cargo test -p vertebra-wire --no-default-features --features pgwire
```

## Acceptance Criteria

- `crates/vertebra-wire` depends unconditionally on `vertebra-db` with `default-features = false, features = ["runtime"]`, enables `vertebra-db/codecs-pg` + `vertebra-db/arrow-ffi` only under `pgwire` and `vertebra-db/pyo3` only under `pyo3`, gates `build.rs` on `CARGO_FEATURE_PYO3` + `CARGO_CFG_UNIX`, and compiles with `--no-default-features --features pgwire` with zero `pyo3` or `libpython` linkage.
- `PgWireServer` handles `SSLRequest`, `CancelRequest`, and `StartupMessage` v3.0, upgrades TLS via `TlsAcceptor`, and authenticates clients via non-panicking `SCRAM-SHA-256`, cleartext, and trust modes.
- Simple and extended queries stream multi-batch `ArrowStreamSource` results in both binary and text formats with bounded portal cursors and accurate bounded `VARCHAR(N)` `atttypmod` descriptors.
- Real PostgreSQL wire client integration tests pass end-to-end over loopback TCP and TLS.

## Notes & Discoveries

- `crates/vertebra-http/build.rs` already gates `pyo3_build_config` on `CARGO_FEATURE_PYTHON`, so depending on `vertebra-http` with `default-features = false, features = ["tls"]` pulls zero Python build artifacts.
- Reuse workspace `tokio-postgres` (already in `vertebra-postgres` dev-dependencies) as a dev-dependency of `vertebra-wire` for high-fidelity client-interop tests in `pgwire_integration.rs`.

[^root-cargo]: `Cargo.toml` — Rust workspace members and shared crate pins.
[^http-cargo]: `crates/vertebra-http/Cargo.toml` — `vertebra-http` optional TLS feature and Python-free rlib setup.
[^http-tls]: `crates/vertebra-http/src/tls.rs::TlsAcceptor` — `rustls` TLS acceptor reused by `pgwire`.
[^db-cancel]: `crates/vertebra-db/src/connection.rs::CancelHandle` — Thread-safe out-of-band query cancellation trait.
[^pg-auth]: `crates/vertebra-postgres/src/auth.rs::Authentication` — PostgreSQL SCRAM-SHA-256 client auth reference.
[^bundler-build]: `crates/vertebra-bundler/build.rs` — Companion crate `build.rs` rpath pattern.
