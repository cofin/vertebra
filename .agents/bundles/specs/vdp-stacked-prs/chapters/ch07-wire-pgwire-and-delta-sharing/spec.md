---
type: Spec
flow_id: vdp-stacked-prs
parent_flow: vdp-stacked-prs
chapter_id: ch07-wire-pgwire-and-delta-sharing
title: "Shared PG Codecs and vertebra-wire (PGWire + Delta Sharing)"
description: "Lift pure-Rust PostgreSQL codecs and Arrow row encoders into vertebra-db, create companion crate and wheel vertebra-wire implementing PGWire v3 and Delta Sharing REST servers, and ship Python bindings and docs."
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters:
  - ch02-arrow-stream-and-c-abi
  - ch05-http-lame-duck-h2-otlp
  - ch06-storage-enterprise-signing
replan_trigger: null
plan_revision: 2
plan_commit: "9e85026a8"
current_task: null
last_verified_checkpoint: "3d2bd9b15"
last_reviewed_commit: 3d2bd9b15
generated:
  by: "flow/0.30.1"
  at: "2027-01-01T22:30:00Z"
verified:
  - by: "agent:code-reviewer"
    at: "2027-01-02T04:50:00Z"
    commit: "3d2bd9b15"
  - by: "agent:spec-reviewer"
    at: "2027-01-01T23:21:01Z"
    commit: "9e85026a8"
sources:
  - id: pg-encoder
    resource: repo:crates/vertebra-postgres/src/arrow/import/encoder.rs::BoundBatchEncoder
    title: "Zero-allocation Arrow-to-PostgreSQL binary row encoder"
  - id: pg-numeric
    resource: repo:crates/vertebra-postgres/src/codecs/numeric.rs::encode_decimal128_binary
    title: "PostgreSQL base-10000 NUMERIC binary and text codecs"
  - id: pg-temporal
    resource: repo:crates/vertebra-postgres/src/codecs/temporal.rs::pg_days_to_ymd
    title: "PostgreSQL 2000-01-01 epoch temporal and interval codecs"
  - id: pg-types
    resource: repo:crates/vertebra-postgres/src/types.rs::TypeCatalog
    title: "PostgreSQL built-in OIDs and session TypeCatalog registry"
  - id: db-postgres
    resource: repo:crates/vertebra-db/src/postgres/mod.rs
    title: "Existing shared PostgreSQL codecs module in vertebra-db"
  - id: http-tls
    resource: repo:crates/vertebra-http/src/tls.rs::TlsAcceptor
    title: "rustls TLS and mTLS acceptor in vertebra-http"
  - id: http-jwks
    resource: repo:crates/vertebra-http/src/jwks.rs::JwksVerifier
    title: "Bearer JWT JWKS verifier in vertebra-http"
  - id: storage-signing
    resource: repo:crates/vertebra-storage/src/signing.rs::S3SignConfig
    title: "Multi-cloud S3, GCS, Azure, and HMAC URL presigners"
  - id: storage-oci
    resource: repo:crates/vertebra-storage/src/oci.rs::OciParConfig
    title: "OCI Object Storage PAR builder and Cavage signer"
  - id: wheel-verify
    resource: repo:tools/scripts/verify_wheels.py::COMPANION_SPECS
    title: "Companion wheel isolation verifier and package registry"
  - id: extras-check
    resource: repo:tools/scripts/check_extras.py::_resolve_companion_native_module
    title: "Companion native module extras parity validator"
tags:
  - wire-protocols
  - pgwire
  - delta-sharing
  - postgres-codecs
  - arrow
  - companion-wheel
---

# Shared PG Codecs and `vertebra-wire` (PGWire + Delta Sharing)

<!-- truth: start -->
- Resolves issues `#722` (PGWire v3 server and shared PG codecs) and `#723` (Delta Sharing REST protocol server) in one stacked PR (`ch07`).
- Lifts pure-Rust PostgreSQL codecs (`numeric`, `temporal`, OIDs, target-kind enums, epoch constants, decoupled `CodecContext`, `TypeCatalog` core without `discover`, and binary `COPY` `BoundBatchEncoder`) into `crates/vertebra-db/src/postgres/` with zero behavior change in `vertebra-postgres`.
- Adds a zero-allocation `Format::Text` row encoder, a unified `PgDataRowEncoder` supporting mixed per-column `Format::Binary`/`Format::Text` `DataRow` messages on the same portal, and an `Arrow DataType -> (pg_oid, typlen, typmod)` mapper honoring bounded `VARCHAR(N)` `atttypmod` Arrow field metadata.
- Creates companion crate `crates/vertebra-wire` (`default = ["pyo3", "pgwire"]`, features `pgwire`, `delta-sharing`, `pyo3`, `extension-module`) depending unconditionally on `vertebra-db` (`default-features = false, features = ["runtime"]`), enabling `vertebra-db/codecs-pg` + `vertebra-db/arrow-ffi` only under `pgwire` and `vertebra-db/pyo3` only under `pyo3`, with `build.rs` gated on `CARGO_FEATURE_PYO3` + `CARGO_CFG_UNIX`.
- Implements `vertebra_wire::pgwire` (SSL/Cancel/Startup v3.0 demuxer, non-panicking `SCRAM-SHA-256`/cleartext/trust auth, simple + extended query portal/cursor state machine streaming `ArrowStreamSource` via `PgDataRowEncoder`, `CancelRequest` routing, pluggable `CatalogProvider` + `QueryExecutor`).
- Implements feature-gated `vertebra_wire::delta_sharing` (all REST endpoints, `/query` NDJSON with predicate/limit/version/timestamp hints, `ShareTableProvider`, fail-closed `JwksVerifier`/Bearer/`.share` auth, and `vertebra-storage` presigning across S3/GCS/Azure Shared Key/Azure User Delegation SAS/OCI Static & Dynamic PAR/HMAC).
- Exposes core-owned `python/vertebra/extensions/wire/` (`vertebra-core[wire]`) with `vertebra.extensions.wire._native` (`gil_used = false`), wires all companion-wheel manifests, CI matrix (`wire-platform`), `Makefile` (`vertebra-wire/delta-sharing`), tests, skills, and OKF/user docs.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Analytical query engines and lakehouse services built on Vertebra need standard wire servers so SQL clients (`psql`, ODBC, JDBC, BI tools) and open data consumers (Delta Sharing clients) can query Arrow-backed datasets directly without proxying through external servers.

This chapter lifts shared PostgreSQL wire codecs out of `vertebra-postgres` into `vertebra-db::postgres` so protocol servers avoid pulling client dialers or triggering `PyInit__native` collisions, then introduces the modular `crates/vertebra-wire` companion crate and `vertebra-core[wire]` wheel implementing PostgreSQL Wire Protocol v3.0 (`#722`) and Delta Sharing REST (`#723`).

### 1.2 Upstream Dependencies & Chapter Stacking

- **`ch02-arrow-stream-and-c-abi`**: Supplies pure-Rust `vertebra_db::ArrowStreamSource` paired with `CancelHandle` and pure-Rust Arrow C Data Interface helpers (`#733`, `#736`).
- **`ch05-http-lame-duck-h2-otlp`**: Adds configurable ALPN to `vertebra_http::tls::TlsAcceptor` so `pgwire` can disable HTTP ALPN tokens during PostgreSQL TLS upgrades (`#726`).
- **`ch06-storage-enterprise-signing`**: Adds S3 STS `session_token`, Azure User Delegation SAS, and dynamic OCI PAR creation to `vertebra-storage` used by Delta Sharing presigned URLs (`#724`).
- **Downstream chapters**: `ch08-wire-arrow-flight-sql` stacks directly on `ch07` to add Arrow Flight and Flight SQL behind Cargo feature `flight`; `ch12` and `ch13` stack their wheel-manifest edits cleanly after `ch07:t04`.

### 1.3 Scoped Codebase Analysis

| Component | Scoped Existing Sources | Reuse & Boundary Decision |
| --- | --- | --- |
| Shared PG Codecs | `crates/vertebra-postgres/src/{codecs/numeric.rs,codecs/temporal.rs,types.rs,arrow/import/encoder.rs}` [^pg-numeric][^pg-temporal][^pg-types][^pg-encoder], `crates/vertebra-db/src/postgres/mod.rs` [^db-postgres] | Lift pure-Rust `PgCodecError`, OIDs, `PgNumeric`, `Format`, target-kind enums (`IntTargetKind`, `FloatTargetKind`, `StringTargetKind`, `DictKeyType`), epoch constants (`UNIX_TO_PG_EPOCH_DAYS`, `UNIX_TO_PG_EPOCH_MICROS`, `MILLIS_PER_DAY`), decoupled `CodecContext`, `TypeCatalog` core, `numeric`, `temporal`, and `BoundBatchEncoder` into `vertebra-db::postgres`; keep `PostgresConnection` and `discover` in `vertebra-postgres`. |
| TLS & Auth | `crates/vertebra-http/src/{tls.rs::TlsAcceptor,jwks.rs::JwksVerifier}` [^http-tls][^http-jwks], `crates/vertebra-postgres/src/auth.rs` | Depend on `vertebra-http` with `default-features = false, features = ["tls"]` to reuse `TlsAcceptor` and `JwksVerifier` without Python linkage; implement server-side RFC 5802/7677 `SCRAM-SHA-256` with `aws-lc-rs`, `hmac`, `sha2`, and `subtle`. |
| Storage Presigning | `crates/vertebra-storage/src/{signing.rs::S3SignConfig,oci.rs::OciParConfig}` [^storage-signing][^storage-oci] | Depend on `vertebra-storage` with `default-features = false` under `feature = "delta-sharing"` for S3 (including STS), GCS, Azure Shared Key, Azure User Delegation SAS (`AzureUserDelegationCache`), OCI (`OciPresignConfig::{Static, Dynamic}`), and `HmacSigner` presigned URLs. |
| Packaging & Parity | `pyproject.toml`, `crates/vertebra-http/pyproject.toml`, `Makefile`, `tools/scripts/{verify_wheels.py,check_extras.py}` [^wheel-verify][^extras-check], `.github/workflows/release.yaml` | Own `python/vertebra/extensions/wire/*.py` in `vertebra-core`, exclude it from `vertebra-server`, and ship only `_native.<ext>` + `_native.pyi` in `vertebra-wire`. |

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Functional Requirements

- **R09 (`#722`)**: Lift `numeric.rs`, `temporal.rs`, OID constants, `TypeCatalog` core (excluding `discover`), and `BoundBatchEncoder` into `crates/vertebra-db/src/postgres/` (gating Arrow code on `all(feature = "codecs-pg", feature = "arrow-ffi")`), re-exporting them in `vertebra-postgres` without changing client behavior. Add a zero-allocation Arrow -> `Format::Text` row encoder and an `Arrow DataType -> (pg_oid, typlen, typmod)` mapper honoring bounded `VARCHAR(N)` `atttypmod` metadata.
- **R09-Wire (`#722`)**: Create `crates/vertebra-wire` implementing `vertebra_wire::pgwire`: startup demuxer (`SSLRequest`, `CancelRequest`, `StartupMessage` v3.0), configurable-ALPN `TlsAcceptor` upgrade, non-panicking `SCRAM-SHA-256` / cleartext / trust `AuthProvider`, simple and extended query (`Parse`/`Bind`/`Describe`/`Execute`/`Flush`/`Sync`/`Close`) portal and cursor state machine streaming `ArrowStreamSource` in binary and text formats, `CancelRequest` routing, and pluggable `CatalogProvider` + `QueryExecutor` traits.
- **R10 (`#723`)**: Add feature-gated `vertebra_wire::delta_sharing` implementing all Delta Sharing REST endpoints (`/shares`, `/shares/{share}`, `/shares/{share}/schemas`, `/shares/{share}/schemas/{schema}/tables`, `/shares/{share}/all-tables`, `/version`, `/metadata`, `/query` NDJSON with `predicateHints`, `jsonPredicateHints`, `limitHint`, `version`, `timestamp`), pluggable async `ShareTableProvider`, `JwksVerifier` / Bearer / `.share` profile auth, and `vertebra-storage` presigned URLs (`S3`, `GCS`, `Azure`, `OCI`, `HmacSigner`).
- **R09/R10-Py (`#722`, `#723`)**: Ship `python/vertebra/extensions/wire/` (`__init__.py`, `_native.pyi`, `pgwire.py`, `delta_sharing.py`) loading `vertebra.extensions.wire._native` via `ensure_module("vertebra.extensions.wire._native", package="vertebra-core[wire]", extra="wire")`, wire all companion-wheel manifests, and publish OKF and user documentation.

### 2.2 Concrete Rust & Python Contracts

#### Shared PostgreSQL Codecs (`crates/vertebra-db/src/postgres/`)
- `pub enum PgCodecError { Data(String), Protocol(String) }`: pure-Rust codec error mapped via `From<PgCodecError> for PostgresError` in `crates/vertebra-postgres/src/errors.rs`.
- Lifted target-kind enums, epoch constants, and decoupled `CodecContext`: lift `IntTargetKind`, `FloatTargetKind`, `StringTargetKind`, `DictKeyType`, `UNIX_TO_PG_EPOCH_DAYS` (`10_957`), `UNIX_TO_PG_EPOCH_MICROS` (`946_684_800_000_000`), `MILLIS_PER_DAY` (`86_400_000`), and pure-Rust `CodecContext` (decoupled from `PostgresConnection` and `postgres-protocol`) into `crates/vertebra-db/src/postgres/` and re-export them in `vertebra-postgres`.
- `pub struct PgTypeDescriptor { pub oid: u32, pub typlen: i16, pub typmod: i32 }`: returned by `arrow_field_to_pg_type(field: &arrow_schema::Field) -> Result<PgTypeDescriptor, PgCodecError>`.
- Bounded `VARCHAR(N)` metadata resolution: checks `postgres.typmod` (`i32` parsed directly when paired with `VARCHAR_OID`/`BPCHAR_OID`) or `vertebra.pg.max_length` / `max_length` (`N > 0` -> `oid = VARCHAR_OID (1043)`, `typlen = -1`, `typmod = N + 4`); unbounded UTF-8 maps to `oid = TEXT_OID (25)`, `typlen = -1`, `typmod = -1`; `Decimal128(p, s)` maps to `oid = NUMERIC_OID (1700)`, `typlen = -1`, `typmod = (((p as i32) << 16) | ((s as i32) & 0x7FF)) + 4`.
- `BoundBatchEncoder<'a>` (`all(feature = "codecs-pg", feature = "arrow-ffi")`): keeps binary `COPY` tuple encoding untouched for `vertebra-postgres` (`COPY ... FROM STDIN (FORMAT binary)`) with bounded `max_field_bytes` / `max_row_bytes` checks and a pluggable fallback encoder hook for driver-specific composite/array paths.
- `BoundTextBatchEncoder<'a>` (`all(feature = "codecs-pg", feature = "arrow-ffi")`): encodes `Format::Text` cells directly into `&mut BytesMut` using `itoa`, `ryu`, `pg_days_to_ymd`, `encode_numeric_text`, hex `\x` `BYTEA`, and `t`/`f` booleans with zero per-cell `String` heap allocations.
- `PgDataRowEncoder<'a>` (`all(feature = "codecs-pg", feature = "arrow-ffi")`): unified PGWire `DataRow` encoder binding a `RecordBatch` once and accepting per-column `column_formats: &[Format]` so a single portal emits all-Text, all-Binary, or mixed per-column `Format::Binary`/`Format::Text` `DataRow` messages directly into `&mut BytesMut` while keeping binary `COPY` tuple encoding in `BoundBatchEncoder` untouched.

#### `vertebra-wire` Crate Layout & Feature Matrix (`crates/vertebra-wire/Cargo.toml`, `build.rs`)
- Crate name: `vertebra-wire`; `[lib] name = "_wire"`; `crate-type = ["cdylib", "rlib"]`.
- Unconditional workspace dependencies: `vertebra-http` (`default-features = false, features = ["tls"]`), `vertebra-db` (`default-features = false, features = ["runtime"]`), `vertebra-core` (`default-features = false, features = ["runtime", "rustls-provider"]`), plus optional `vertebra-storage` (`default-features = false`).
- Feature flags:
  - `default = ["pyo3", "pgwire"]`
  - `pgwire = ["vertebra-db/codecs-pg", "vertebra-db/arrow-ffi"]`
  - `delta-sharing = ["dep:vertebra-storage", "dep:hyper", "dep:hyper-util", "dep:http", "dep:http-body-util", "dep:url", "dep:serde", "dep:serde_json"]`
  - `pyo3 = ["dep:pyo3", "vertebra-core/pyo3", "vertebra-db/pyo3"]`
  - `extension-module = ["pyo3", "pyo3/extension-module"]`
- `crates/vertebra-wire/build.rs`: gates all `pyo3_build_config` calls on `CARGO_FEATURE_PYO3` and Unix link/rpath flags on `CARGO_CFG_UNIX` (never host `#[cfg(unix)]`).
- `crates/vertebra-wire/pyproject.toml` sets `[tool.maturin] features = ["extension-module", "pgwire", "delta-sharing"]` so wheel builds ship both protocols while pure-Rust builds select minimal feature slices.

#### PGWire Server Traits (`vertebra_wire::pgwire`)
- `AuthProvider` (`Send + Sync`): `auth_method(&self, user: &str, database: &str) -> AuthMethod`, `verify_cleartext(...)`, `scram_credentials(&self, user: &str) -> Result<Option<StoredScramCredentials>, PgWireError>`.
- `CatalogProvider` (`Send + Sync`): `server_parameters(&self, session: &SessionInfo) -> Vec<(String, String)>`, `type_catalog(&self) -> Arc<TypeCatalog>`, `try_handle_catalog_query(&self, session: &SessionInfo, sql: &str) -> Option<PgQueryOutcome>`.
- `QueryExecutor` (`Send + Sync`): `prepare(&self, session: &SessionInfo, sql: &str, param_oids: &[u32]) -> BoxFuture<'_, Result<PreparedPlan, PgWireError>>`, `execute_simple(&self, session: &SessionInfo, sql: &str) -> BoxFuture<'_, Result<PgQueryOutcome, PgWireError>>`, `execute_portal(&self, session: &SessionInfo, plan: &PreparedPlan, params: &[Option<Bytes>], param_formats: &[Format]) -> BoxFuture<'_, Result<PgQueryOutcome, PgWireError>>`.
- `PgQueryOutcome`: `Rows { schema: SchemaRef, stream: Box<dyn ArrowStreamSource>, command_tag: String }`, `CommandComplete { tag: String }`, `Empty`.
- `PgWireServer`: `bind(config: PgWireConfig, auth: Arc<dyn AuthProvider>, catalog: Arc<dyn CatalogProvider>, executor: Arc<dyn QueryExecutor>) -> Result<Self, PgWireError>`, `local_addr()`, `serve(shutdown: watch::Receiver<bool>)`.

#### Delta Sharing Traits & Endpoints (`vertebra_wire::delta_sharing`)
- `ShareTableProvider` (`Send + Sync`): async methods `list_shares`, `get_share`, `list_schemas`, `list_tables`, `list_all_tables`, `table_version`, `table_metadata`, `query_table`.
- `DeltaSharingAuth`: `Jwks(Arc<JwksVerifier>)` (`JwksVerifier::verify_headers_for_ingress` maps `Ok(None) => Err(DeltaSharingError::Unauthenticated)` so missing Bearer tokens fail closed), `StaticTokens(Vec<BearerTokenEntry>)`, `Profile(ShareProfile)`, or `Custom(Arc<dyn DeltaSharingAuthenticator>)`.
- `OciPresignConfig` (`crates/vertebra-wire/src/delta_sharing/presign.rs`): `pub enum OciPresignConfig { Static(OciParConfig), Dynamic(Arc<OciObjectStore>) }`.
- `PresignBackend`: `S3(S3SignConfig)`, `Gcs(GcsSignConfig)`, `Azure(AzureSasConfig)`, `AzureUserDelegation(Arc<AzureUserDelegationCache>)`, `Oci(OciPresignConfig)`, `Hmac { signer: HmacSigner, base_url: String }`.
- `DeltaSharingServer`: serves `/shares`, `/shares/{share}`, `/shares/{share}/schemas`, `/shares/{share}/schemas/{schema}/tables`, `/shares/{share}/all-tables`, `/shares/{share}/schemas/{schema}/tables/{table}/version`, `/metadata`, and `/query` (streaming NDJSON with `Delta-Table-Version` response header).

#### Python Facades & Companion Wheel Contract (`python/vertebra/extensions/wire/`)
- `PgWireConfig`, `PgWireAuthConfig`, `PgWireServer` (`pgwire.py`) and `DeltaSharingConfig`, `DeltaSharingProfile`, `DeltaSharingPresignConfig`, `DeltaSharingServer` (`delta_sharing.py`) exported from `python/vertebra/extensions/wire/__init__.py`.
- Native module `vertebra.extensions.wire._native` (`#[pymodule(name = "_native", gil_used = false)]`) exports `FREE_THREADED`, `GIL_USED`, `__version__`, `PgWireServerHandle`, `DeltaSharingServerHandle`, releasing the GIL on every bind/serve/shutdown boundary.
- `COMPANION_SPECS["wire"]` pins `exports = ("PgWireServerHandle", "DeltaSharingServerHandle", "FREE_THREADED", "GIL_USED")` and `leaked_core_attr = "PgWireServerHandle"`; `Makefile` adds `vertebra-wire/delta-sharing` to `lint-rs`/`rs-test`; `.github/workflows/release.yaml` adds the non-excluded `wire-platform` matrix group (`p1: wire`), `verify_dists::expected_pkgs`, `test_wheels` leak checks, and `expected_count` (`14 -> 15` on `windows-11-arm`, `18 -> 19` elsewhere); `tests/unit/test_freethreaded_gil.py` adds `PgWireServerHandle`/`DeltaSharingServerHandle` to `_IMMUTABLE_PYCLASSES`; `crates/vertebra-core/src/runtime.rs` (canonical owner of `format_runtime_thread_name_and_worker_resolution` after `ch01:t02`) adds `"wire"`.

### 2.3 Non-Goals / Out-of-Scope

- Arrow Flight and Flight SQL belong to `ch08-wire-arrow-flight-sql`, not `ch07`.
- No SQL parser or query optimizer inside `vertebra-wire`; SQL execution stays behind `QueryExecutor` and `ShareTableProvider`.
- No new top-level `python/vertebra/wire/` directory; Python code lives exclusively under `python/vertebra/extensions/wire/`.
- No MD5 authentication in `pgwire` (only `SCRAM-SHA-256`, cleartext when explicitly configured, and trust for loopback/testing).

### 2.4 Failure Modes & Invariants

- **Zero `libpython` or `PyInit__native` leaks**: `cargo check -p vertebra-wire --no-default-features --features pgwire` and `--features delta-sharing` must link zero `libpython` symbols and emit zero `PyInit__native` symbols.
- **Non-panicking wire parsing & SCRAM**: Malformed startup packets, oversized messages (`> max_message_bytes`), truncated frames, invalid UTF-8, or malformed `SCRAM-SHA-256` messages must return structured protocol/auth errors (`08P01` / `28P01`) and never panic.
- **Constant-time secrets & credential expiry**: SCRAM `ClientProof`, static Delta Sharing tokens, and `.share` profile tokens use `subtle::ConstantTimeEq`; expired `.share` profiles fail closed with HTTP `401`.
- **Bounded memory & cancellation cleanup**: Active PGWire portals stream `ArrowStreamSource` batches incrementally without buffering full results; `CancelRequest` and socket drop cancel the active `CancelHandle` and evict the `(pid, secret_key)` registry entry.
- **Wheel isolation parity**: `vertebra-core` owns `python/vertebra/extensions/wire/*.py` (excluding `_native.pyi` and binaries), `vertebra-server` excludes `python/vertebra/extensions/wire/**`, and `vertebra-wire` ships only `_native.<ext>` + `_native.pyi`.

## 3. Documentation & OKF Knowledge Plan

Status: `[11/11 files documented]`

| Target File | Kind | Owning Task | Update Summary |
| --- | --- | --- | --- |
| `.agents/bundles/knowledge/domains/extensions/wire-protocols.md` | OKF (new) | `ch07:t04` | Document `vertebra-db::postgres` shared codecs, `vertebra-wire` (`pgwire`, `delta-sharing`), feature gates, and Python facades. |
| `.agents/bundles/knowledge/domains/index.md` | OKF | `ch07:t04` | Register `extensions/wire-protocols.md` in domain index. |
| `.agents/bundles/knowledge/index.md` | OKF | `ch07:t04` | Register `extensions/wire-protocols.md` in knowledge index. |
| `.agents/bundles/index.md` | OKF | `ch07:t04` | Register `extensions/wire-protocols.md` under `extensions:` in root bundle index. |
| `.agents/bundles/product/tech-stack.md` | OKF | `ch07:t04` | Add `vertebra-wire` companion crate and `vertebra-core[wire]` extra. |
| `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md` | OKF | `ch07:t04` | Update companion wheel count (`17` companion crates, `19` total wheels) and `extensions/wire/` ownership rules. |
| `AGENTS.md` | Instructions | `ch07:t04` | Add `vertebra-wire` to crate list, update PyO3 extension count (`18`) and companion wheel count (`17` / `19` total), and include `vertebra-wire/delta-sharing` in lint/test notes. |
| `.agents/skills/review-pyo3-bridge/SKILL.md` | Skill | `ch07:t04` | Add `vertebra-wire` and `python/vertebra/extensions/wire/_native.pyi` to PyO3 extension crate inventory (`18` crates) and focused command. |
| `docs/usage/wire-protocols.md` | User Docs (new) | `ch07:t04` | Cold-reader guide for PGWire v3 and Delta Sharing REST servers in Rust and Python. |
| `docs/usage/index.md` | User Docs | `ch07:t04` | Link `Wire Protocols` page in usage index. |
| `zensical.toml` | User Docs | `ch07:t04` | Add `Wire Protocols` page to site navigation. |

## 4. Requirement-to-Task Traceability Matrix

| Req ID | Issue | Task ID | Verification Strategy |
| --- | --- | --- | --- |
| `R09` (codecs) | `#722` | `ch07:t01` | Unit tests for lifted numeric/temporal/catalog codecs, binary + text Arrow row encoders, `VARCHAR(N)` `atttypmod`, and `vertebra-postgres` regression tests. |
| `R09` (pgwire) | `#722` | `ch07:t02` | Pure-Rust `--no-default-features --features pgwire` tests: SCRAM-SHA-256 vectors, startup/SSL/Cancel demux, simple + extended portal streaming, ODBC `VARCHAR(N)` `RowDescription`, and real loopback PG client round-trips. |
| `R10` (delta-sharing) | `#723` | `ch07:t03` | Pure-Rust `--no-default-features --features delta-sharing` integration tests: all REST endpoints, NDJSON streaming, predicate/limit/version/timestamp hints, JWKS/`.share` auth, and S3/GCS/Azure/OCI/HMAC presigning. |
| `R09`, `R10` (packaging & docs) | `#722`, `#723` | `ch07:t04` | Python unit + loopback integration tests, `check_extras.py`, `check_package_metadata.py`, `stubtest`, `test_freethreaded_gil.py`, wheel-manifest tests, and `flow okf validate --strict`. |

## 5. Implementation Plan

- [x] [3d2bd9b] `ch07:t01` — Lift shared PG codecs, `TypeCatalog` core, and `BoundBatchEncoder` into `vertebra-db::postgres` and add text row encoder + `VARCHAR(N)` typmod mapper ([`tasks/t01-lift-pg-codecs-and-arrow-encoders.md`](tasks/t01-lift-pg-codecs-and-arrow-encoders.md))
- [x] [3d2bd9b] `ch07:t02` — Scaffold `crates/vertebra-wire` and implement `vertebra_wire::pgwire` server, SCRAM-SHA-256 auth, and portal state machine ([`tasks/t02-scaffold-vertebra-wire-and-pgwire.md`](tasks/t02-scaffold-vertebra-wire-and-pgwire.md))
- [x] [3d2bd9b] `ch07:t03` — Implement feature-gated `vertebra_wire::delta_sharing` REST server, auth, and multi-cloud presigning ([`tasks/t03-delta-sharing-rest-server.md`](tasks/t03-delta-sharing-rest-server.md))
- [x] [3d2bd9b] `ch07:t04` — Add `python/vertebra/extensions/wire/`, PyO3 bridge, companion wheel manifests, OKF chapter, and user docs ([`tasks/t04-wire-python-bindings-packaging-and-docs.md`](tasks/t04-wire-python-bindings-packaging-and-docs.md))

### Build Pre-Step (After Rust Changes)

```bash
uv run --no-sync maturin develop --uv -m crates/vertebra-wire/Cargo.toml
```

### Fast Chapter Check (`< 60s`)

```bash
cargo test -p vertebra-db --no-default-features --features codecs-pg,arrow-ffi && cargo test -p vertebra-wire --no-default-features --features pgwire,delta-sharing && uv run --no-sync python -m mypy.stubtest vertebra.extensions.wire._native && uv run --no-sync pytest tests/unit/extensions/test_wire.py tests/unit/build/packaging/test_extension_wheels.py -q --tb=short && uv run --no-sync python tools/scripts/check_extras.py && uv run --no-sync python tools/scripts/check_package_metadata.py && make review-check
```

Reserve slow release verification—including `make wire-wheel-check`, `make core-wheel-check`, `make server-wheel-check`, full `make test`, and full `make docs`—for PR closeout and CI.

## 6. Current State & Remaining Plan Snapshot

- **State**: `completed` (`status: stable`, `plan_revision: 2`, `plan_commit: "9e85026a8"`, `last_verified_checkpoint: "3d2bd9b15"`, `last_reviewed_commit: "3d2bd9b15"`).
- **Progress**: `4/4` tasks completed (`#722` and `#723` resolved).
- **Next Active Task**: None (chapter completed and verified).

[^pg-encoder]: `crates/vertebra-postgres/src/arrow/import/encoder.rs::BoundBatchEncoder` — Zero-allocation Arrow-to-PostgreSQL binary row encoder.
[^pg-numeric]: `crates/vertebra-postgres/src/codecs/numeric.rs::encode_decimal128_binary` — PostgreSQL base-10000 `NUMERIC` binary and text codecs.
[^pg-temporal]: `crates/vertebra-postgres/src/codecs/temporal.rs::pg_days_to_ymd` — PostgreSQL `2000-01-01` epoch temporal and interval codecs.
[^pg-types]: `crates/vertebra-postgres/src/types.rs::TypeCatalog` — PostgreSQL built-in OIDs and session `TypeCatalog` registry.
[^db-postgres]: `crates/vertebra-db/src/postgres/mod.rs` — Existing shared PostgreSQL codecs module in `vertebra-db`.
[^http-tls]: `crates/vertebra-http/src/tls.rs::TlsAcceptor` — `rustls` TLS and mTLS acceptor in `vertebra-http`.
[^http-jwks]: `crates/vertebra-http/src/jwks.rs::JwksVerifier` — Bearer JWT JWKS verifier in `vertebra-http`.
[^storage-signing]: `crates/vertebra-storage/src/signing.rs::S3SignConfig` — Multi-cloud S3, GCS, Azure, and HMAC URL presigners.
[^storage-oci]: `crates/vertebra-storage/src/oci.rs::OciParConfig` — OCI Object Storage PAR builder and Cavage signer.
[^wheel-verify]: `tools/scripts/verify_wheels.py::COMPANION_SPECS` — Companion wheel isolation verifier and package registry.
[^extras-check]: `tools/scripts/check_extras.py::_resolve_companion_native_module` — Companion native module extras parity validator.
