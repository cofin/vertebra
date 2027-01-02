---
type: Spec
flow_id: vdp-stacked-prs
parent_flow: vdp-stacked-prs
chapter_id: ch12-snowflake-driver-and-wheel
title: "Pure-Rust Snowflake Driver, Arrow Streaming, and Companion Wheel"
description: "Add optional companion crate and wheel vertebra-snowflake with pure-Rust JWT/OAuth/password auth, SQL REST API v2 execution, origin-isolated Arrow IPC chunk streaming, Python/DB-API/SQLAlchemy/SQLSpec adapters, and release packaging."
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters:
  - ch02-arrow-stream-and-c-abi
replan_trigger: null
plan_revision: 2
plan_commit: "9e85026a8"
current_task: null
last_verified_checkpoint: "6f2a8d320"
last_reviewed_commit: "6f2a8d320"
generated:
  by: "flow/0.30.1"
  at: "2027-01-01T22:30:00Z"
verified:
  - by: "agent:code-reviewer"
    at: "2027-01-02T05:14:00Z"
    commit: "6f2a8d320"
  - by: "agent:spec-reviewer"
    at: "2027-01-01T23:21:01Z"
    commit: "9e85026a8"
sources:
  - id: root-spec
    resource: repo:.agents/bundles/specs/vdp-stacked-prs/spec.md
    title: "Master stacked-PR roadmap and R16 Snowflake requirements"
  - id: dbx-cargo
    resource: repo:crates/vertebra-databricks/Cargo.toml
    title: "Databricks companion crate template"
  - id: dbx-download
    resource: repo:crates/vertebra-databricks/src/download.rs::PresignedDownloader
    title: "Origin-isolated presigned result chunk downloader pattern"
  - id: dbx-arrow-ipc
    resource: repo:crates/vertebra-databricks/src/arrow_ipc.rs::DatabricksArrowShmStream
    title: "Multi-chunk Arrow IPC SHM streaming template"
  - id: db-registry
    resource: repo:python/vertebra/db/registry.py::DatabaseRegistry
    title: "Database URL registry and pool deduplication"
  - id: db-common
    resource: repo:python/vertebra/db/driver/_common.py::CommonDriverMixin
    title: "Dialect tags and shared database driver mixin"
  - id: core-broker
    resource: repo:crates/vertebra-core/src/broker/mod.rs::DIALECT_TAG_SYBASE
    title: "Rust shared-memory broker dialect tag registry"
  - id: root-pyproject
    resource: repo:pyproject.toml
    title: "Root vertebra-core manifest, extras, and SQLAlchemy entry points"
  - id: verify-wheels
    resource: repo:tools/scripts/verify_wheels.py::COMPANION_SPECS
    title: "Companion wheel isolation verifier registry"
tags:
  - snowflake
  - arrow
  - drivers
  - pyo3
  - sqlalchemy
  - sqlspec
  - packaging
---

# Chapter 12: Pure-Rust Snowflake Driver & Companion Wheel (`#727`)

<!-- truth: start -->
- Resolves `#727` (`R16`) by adding companion crate `crates/vertebra-snowflake` (`vertebra-snowflake`, extra `vertebra-core[snowflake]`, URL scheme `snowflake://`) modeled on `crates/vertebra-databricks` with zero new top-level `python/vertebra/` namespaces [^root-spec] [^dbx-cargo].
- Compiles cleanly both with default PyO3 bindings (`default = ["pyo3"]`, `gil_used = false`, runtime thread name `vtb-snowflake` <= 15 bytes) and as pure Rust (`--no-default-features`) with zero `libpython` linkage [^root-spec].
- Implements pure-Rust key-pair JWT (`jsonwebtoken` + `aws-lc-rs` + `pkcs8` with `encryption`/`pem`/`pkcs5` for passphrase-encrypted PKCS#8 PEM keys), OAuth2 / external-token / workload-identity bearer tokens, password/MFA session login, SQL REST API v2 async submit/poll/cancel, and session context (`warehouse`, `role`, `database`, `schema`) [^root-spec].
- Streams Arrow IPC result partitions through an origin-isolated `PresignedDownloader` with bounded prefetch concurrency and gzip/zstd decompression into `vertebra_db::ArrowStreamSource` (`ch02`) and `ShmArrowStreamWriter` (`VTBARROW`) [^dbx-download] [^dbx-arrow-ipc].
- Registers `DIALECT_TAG_SNOWFLAKE: u16 = 17` in `crates/vertebra-core/src/broker/mod.rs`[^core-broker] and `SNOWFLAKE_DIALECT_TAG = 17` in `db/driver/_common.py`, `snowflake://` in `DatabaseRegistry`, DB-API 2.0, `snowflake.vertebra` / `snowflake.vertebra_async` SQLAlchemy + Alembic dialects, SQLSpec adapter, and companion wheel packaging stacked directly after `ch07:t04` (`wire`) [^db-registry] [^db-common] [^root-pyproject] [^verify-wheels].
<!-- truth: end -->

## 1. Specification, Context & Provenance

### Problem Statement & Objectives

Vertebra ships 14 native database and cache companion wheels, including pure-Rust REST/Arrow drivers for BigQuery and Databricks, yet lacks native Snowflake connectivity (`#727`) [^root-spec]. Enterprise analytics and federated DataFusion (`ch16`) workloads need a zero-C-dependency Rust Snowflake driver that supports key-pair JWT and workload-identity auth, streams Arrow result chunks safely without credential leaks, exposes free-threaded PyO3 bindings (`gil_used = false`), and integrates into `DatabaseRegistry`, DB-API, SQLAlchemy, and SQLSpec.

### Upstream Dependencies & Provenance

- **Depends on**: `ch02-arrow-stream-and-c-abi` (for `ArrowStreamSource`, `CancelHandle`, and `ch01`'s pure-Rust `vertebra_core::runtime` + optional `pyo3` conventions) [^root-spec].
- **Packaging Rebase Stack**: `ch12:t04` manifest edits (`pyproject.toml`, `crates/vertebra-http/pyproject.toml`, `Makefile`, `tools/scripts/verify_wheels.py`, `.github/workflows/release.yaml`, wheel tests) stack cleanly on top of `ch07` (`wire`), and `ch13` (`lake`) stacks after `ch12` [^root-spec].
- **Template Anchors**: `crates/vertebra-databricks/` [^dbx-cargo] [^dbx-download] [^dbx-arrow-ipc], `python/vertebra/db/registry.py` [^db-registry], `python/vertebra/db/driver/_common.py` [^db-common], `pyproject.toml` [^root-pyproject], and `tools/scripts/verify_wheels.py` [^verify-wheels].

## 2. Requirements, Concrete Contracts & Architecture

### Crate & Pure-Rust Architecture (`crates/vertebra-snowflake/`)

- **Cargo & Build Contract**:
  - Crate `vertebra-snowflake`, lib name `_snowflake`, `crate-type = ["cdylib", "rlib"]`.
  - Features: `default = ["pyo3"]`, `pyo3 = ["dep:pyo3", "vertebra-db/pyo3"]`, `extension-module = ["pyo3", "pyo3/extension-module"]`.
  - `build.rs` mandates `CARGO_FEATURE_PYO3` + `CARGO_CFG_UNIX` checks (via `std::env::var_os`) so `--no-default-features` links zero `libpython` symbols across all hosts and cross-targets.
  - Runtime config uses label `"snowflake"` (`vtb-snowflake`, 13 bytes <= 15-byte OS limit).
  - Add `pub const DIALECT_TAG_SNOWFLAKE: u16 = 17;` to `crates/vertebra-core/src/broker/mod.rs`[^core-broker] alongside `SNOWFLAKE_DIALECT_TAG = 17` in `python/vertebra/db/driver/_common.py`.
- **Authentication Contract (`auth.rs`, `token.rs`)**:
  - **Key-Pair JWT (`KEYPAIR_JWT`)**: Load RSA PKCS#8 private key PEM (supporting unencrypted and standard PBES2 passphrase-encrypted PEM via `pkcs8 = { version = "0.10", features = ["encryption", "pem", "pkcs5"] }` or verified workspace equivalent in `Cargo.toml`), compute SHA-256 fingerprint of SPKI DER (`SHA256:<base64>`), sign RS256 JWT (`iss = "<ACCOUNT>.<USER>.SHA256:<fp>"`, `sub = "<ACCOUNT>.<USER>"`, `iat`, `exp = iat + 3540s`) via workspace `jsonwebtoken` + `aws-lc-rs`, cache until margin before expiry, and send `Authorization: Bearer <jwt>` with `X-Snowflake-Authorization-Token-Type: KEYPAIR_JWT`.
  - **OAuth2 / External Token / Workload Identity (`OAUTH` / `PROGRAMMATIC_ACCESS_TOKEN`)**: Static or callback-refreshed `TokenSource` with TTL caching and single `401` force-refresh retry, sending `Authorization: Bearer <token>` plus configured `X-Snowflake-Authorization-Token-Type`.
  - **Password / MFA Login (`SNOWFLAKE_TOKEN`)**: Authenticate against `/session/v1/login-request` (`account`, `user`, `password`, optional `passcode` / `authenticator`), cache session + master tokens, renew via `/session/token-request` on expired session (`390112`), and close session on client shutdown.
- **SQL REST API v2 & Arrow Streaming Contract (`rest_client.rs`, `download.rs`, `arrow_ipc.rs`, `arrow_stream.rs`)**:
  - Submit via `POST /api/v2/statements?async=true` (with `warehouse`, `role`, `database`, `schema`, typed `bindings`, `timeout`, and `parameters`), poll `GET /api/v2/statements/{handle}?partition={idx}` with bounded exponential backoff (`100ms`..`2000ms`), and cancel via `POST /api/v2/statements/{handle}/cancel` wired to `vertebra_db::CancelHandle`.
  - Download external Arrow IPC result partitions through an origin-isolated `PresignedDownloader` (`reqwest::redirect::Policy::none()`, manual redirect loop <= 5 hops, strips `Authorization` on initial and redirected requests, honors custom `ca_pem`, bounded concurrency `PRESIGNED_PREFETCH_CONCURRENCY = 4`).
  - Decompress `gzip` (`flate2`) and `zstd` (`zstd`) Arrow IPC partitions under a hard `DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES` (`512 MiB`) limit, expose `SnowflakeArrowStream: vertebra_db::ArrowStreamSource`, and stream directly into `ShmArrowStreamWriter` (`/vtb-sf-*` `VTBARROW` SHM regions with inline delivery below `threshold_rows` / `64 KiB`).
- **PyO3 & Python Adapter Surface (`python/vertebra/db/adapters/snowflake/`)**:
  - Native exports (`vertebra.db.adapters.snowflake._native`, `gil_used = false`): `SyncSnowflakeClient`, `AsyncSnowflakeClient`, `SyncSnowflakeCursor`, `AsyncSnowflakeCursor`, `FREE_THREADED`, `GIL_USED`, `__version__`.
  - Python adapter modules: `__init__.py`, `_native.pyi`, `auth.py`, `config.py`, `core.py`, `driver.py` (`_SnowflakeDriverBase` with `__slots__ = ()`, `SyncSnowflakeDriver`, `AsyncSnowflakeDriver` with `aclose()`, `SyncSnowflakePipeline`, `AsyncSnowflakePipeline`), registered under `snowflake://` with `SNOWFLAKE_DIALECT_TAG = 17`.
  - Extensions: DB-API 2.0 (`db/dbapi/_sync.py`), SQLAlchemy dialects (`snowflake.vertebra`, `snowflake.vertebra_async` + `SnowflakeAlembicImpl`), and SQLSpec adapter (`extensions/sqlspec/adapters/snowflake/`).

### Non-Goals / Out-of-Scope

- Do not add a new top-level `python/vertebra/snowflake/` namespace (`python/vertebra/db/adapters/snowflake/` owns all Snowflake Python code) [^root-spec].
- Do not add browser-interactive SSO (`externalbrowser`) popup loops inside Rust; external-token and workload-identity callbacks handle delegated interactive auth from Python.
- Do not implement Snowpipe Streaming gRPC or internal-stage `PUT`/`GET` file encryption in this chapter; bulk load uses SQL staging or batched parameterized `INSERT` / `COPY INTO` matching Databricks.

### Failure Modes & Invariants

- **Credential & Origin Isolation**: `PresignedDownloader` must never attach `Authorization` headers or Snowflake session tokens to S3/Azure/GCS chunk downloads or redirects. All tokens, private keys, passphrases, and passwords must be redacted in `Debug` and error strings.
- **Decompression Bomb & Memory Bounds**: Reject empty, truncated, or oversized (`> 512 MiB`) gzip/zstd chunk payloads with `SnowflakeError::Codec`; bound concurrent chunk prefetching to 4 in-flight partitions.
- **Strict TLS & Pure-Rust Linkage**: `tls_profile="strict"` requires TLS 1.3 and `https://` on account REST endpoints; `--no-default-features` must compile cleanly without `pyo3` or `libpython`.
- **Wheel Isolation**: `vertebra-core` excludes `python/vertebra/db/adapters/snowflake/_native.pyi` and binaries; `vertebra-snowflake` ships only `_native.<ext>` and `_native.pyi`; `check_extras.py` resolves `vertebra.db.adapters.snowflake._native` automatically to `vertebra-core[snowflake]`.

## 3. Documentation & OKF Knowledge Plan

Status: [5/5 files documented]

| Target File | Kind | Summary of Update |
| --- | --- | --- |
| `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` | OKF | Add Snowflake adapter entry (key-pair JWT, OAuth, password/MFA, SQL REST API v2, Arrow IPC streaming, `snowflake://`) [^root-spec]. |
| `.agents/bundles/product/tech-stack.md` | OKF | Record `vertebra-snowflake` crate, `snowflake` extra, and `snowflake.vertebra` / `snowflake.vertebra_async` SQLAlchemy entry points [^root-spec]. |
| `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md` | OKF | Update companion wheel count, `release.yaml` `wire-platform` matrix (`p2`), and Windows `delvewheel` namespace list for `vertebra-snowflake` [^root-spec]. |
| `AGENTS.md` | Agent Docs | Update PyO3 extension crate count and list to include `vertebra-snowflake` (`vertebra.db.adapters.snowflake._native`). |
| `.agents/skills/review-pyo3-bridge/SKILL.md` | Review Skill | Update PyO3 extension crate count, stub list, and focused test command to include `vertebra-snowflake`. |

## 4. Requirement-to-Task Traceability Matrix

| Req ID | Task ID | Verification Strategy |
| --- | --- | --- |
| `R16` (Rust crate, auth, SQL REST API v2) | `ch12:t01` | Rust unit tests for key-pair JWT signing/fingerprint/rotation, OAuth/PAT/password-MFA login, SQL API v2 request/poll/cancel/session context, plus `cargo check -p vertebra-snowflake --no-default-features`. |
| `R16` (Presigned Arrow streaming, `ArrowStreamSource`, PyO3) | `ch12:t02` | Mock HTTP/Arrow Rust integration tests (`crates/vertebra-snowflake/tests/it.rs`) verifying origin isolation, gzip/zstd decompression bounds, `ArrowStreamSource` + `VTBARROW` SHM delivery, and PyO3 client/cursor lifecycle. |
| `R16` (Python adapter, registry, DB-API, SQLAlchemy, SQLSpec) | `ch12:t03` | Python unit suites in `tests/unit/db/adapters/snowflake/`, SQLAlchemy dialect/Alembic tests, SQLSpec adapter contract tests, `ruff`, `mypy`, and `mypy.stubtest`. |
| `R16` (Companion wheel packaging & OKF docs) | `ch12:t04` | Manifest/metadata checks (`check_extras.py`, `check_package_metadata.py`), `test_freethreaded_gil.py`, `test_optional_driver_wheels.py`, `test_extension_wheels.py`, runtime thread-name test, `flow okf validate`, and `make review-check`. |

## 5. Implementation Plan

- [x] [6f2a8d3] `ch12:t01` — Scaffold `crates/vertebra-snowflake` with pure-Rust auth, SQL REST API v2 submit/poll/cancel, and session context (`tasks/t01-snowflake-crate-auth-and-rest-api.md`)
- [x] [6f2a8d3] `ch12:t02` — Add origin-isolated `PresignedDownloader`, gzip/zstd Arrow IPC `ArrowStreamSource` + `VTBARROW` SHM streaming, PyO3 bindings, and mock HTTP/Arrow tests (`tasks/t02-snowflake-arrow-streaming-and-pyo3.md`)
- [x] [6f2a8d3] `ch12:t03` — Implement Python adapter, `DatabaseRegistry`, `SNOWFLAKE_DIALECT_TAG = 17`, DB-API, SQLAlchemy + Alembic, SQLSpec adapter, and unit tests (`tasks/t03-snowflake-python-adapter-and-extensions.md`)
- [x] [6f2a8d3] `ch12:t04` — Wire companion-wheel manifests, CI release matrix, wheel/GIL tests, review routing, and OKF docs (`tasks/t04-snowflake-wheel-packaging-and-docs.md`)

### Fast Chapter Check (`< 60s`)

```bash
cargo fmt --all -- --check && cargo clippy -p vertebra-snowflake --all-targets -- -D warnings && cargo check -p vertebra-snowflake --no-default-features && cargo test -p vertebra-snowflake && uv run --no-sync pytest tests/unit/db/adapters/snowflake tests/unit/test_freethreaded_gil.py tests/unit/db/test_optional_driver_wheels.py tests/unit/build/packaging/test_extension_wheels.py -k snowflake -q --tb=short && uv run --no-sync ruff check python/vertebra/db/adapters/snowflake python/vertebra/extensions/sqlalchemy/dialects/snowflake python/vertebra/extensions/sqlspec/adapters/snowflake tests/unit/db/adapters/snowflake && uv run --no-sync python tools/scripts/check_extras.py && uv run --no-sync python tools/scripts/check_package_metadata.py && flow okf validate --strict --json && make review-check
```

At PR closeout (outside the fast loop), build and run `make snowflake-wheel-check` and `make snowflake-test` after rebasing packaging manifests onto `ch07` (`wire`).

## 6. Current State & Remaining Plan Snapshot

- **State**: `completed` (`status: stable`, `plan_revision: 2`, `plan_commit: "9e85026a8"`, `last_verified_checkpoint: "6f2a8d320"`, `last_reviewed_commit: "6f2a8d320"`).
- **Progress**: `4/4` tasks completed (`ch12:t01`..`ch12:t04` at `6f2a8d320`).
- **Next Task**: None (chapter completed and reviewed).

[^root-spec]: `.agents/bundles/specs/vdp-stacked-prs/spec.md` — Master stacked-PR roadmap and R16 Snowflake requirements.
[^dbx-cargo]: `crates/vertebra-databricks/Cargo.toml` — Databricks companion crate template.
[^dbx-download]: `crates/vertebra-databricks/src/download.rs::PresignedDownloader` — Origin-isolated presigned result chunk downloader pattern.
[^dbx-arrow-ipc]: `crates/vertebra-databricks/src/arrow_ipc.rs::DatabricksArrowShmStream` — Multi-chunk Arrow IPC SHM streaming template.
[^db-registry]: `python/vertebra/db/registry.py::DatabaseRegistry` — Database URL registry and pool deduplication.
[^db-common]: `python/vertebra/db/driver/_common.py::CommonDriverMixin` — Dialect tags and shared database driver mixin.
[^core-broker]: `crates/vertebra-core/src/broker/mod.rs::DIALECT_TAG_SYBASE` — Rust shared-memory broker dialect tag registry.
[^root-pyproject]: `pyproject.toml` — Root vertebra-core manifest, extras, and SQLAlchemy entry points.
[^verify-wheels]: `tools/scripts/verify_wheels.py::COMPANION_SPECS` — Companion wheel isolation verifier registry.
