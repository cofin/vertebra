---
type: Chapter
flow_id: native-drivers-expansion
chapter_id: ch01-databricks
title: "Native Databricks SQL Driver Wheel"
description: "Deliver the optional pure-Rust vertebra-databricks PyO3 companion wheel with REST v2.0, HiveServer2 Thrift over HTTP, Arrow SHM cursors, and Python adapters."
status: draft
state: planned
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters: []
replan_trigger: null
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
current_task: ch01-databricks:t01
last_verified_checkpoint: null
last_reviewed_commit: 1e737c47
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T19:45:00Z"
sources:
  - id: research-dossier
    resource: .agents/bundles/research/native-drivers-for-remaining-engines_20261205.md
    title: "Feasibility dossier for pure-Rust driver wheels"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Root multi-chapter specification for four native driver wheels"
  - id: cargo-workspace
    resource: src/rs/Cargo.toml
    title: "Rust workspace members and pinned reqwest, arrow-ipc, and lz4_flex dependencies"
  - id: db-connection
    resource: src/rs/vertebra-db/src/connection.rs
    title: "Shared transport module with stale TLS comment on line 36"
  - id: db-lib
    resource: src/rs/vertebra-db/src/lib.rs
    title: "Shared aws-lc-rs rustls provider installer and re-exports"
  - id: bigquery-crate
    resource: src/rs/vertebra-bigquery/Cargo.toml
    title: "Reference HTTP and Arrow IPC companion crate manifest"
  - id: bigquery-pyproject
    resource: src/rs/vertebra-bigquery/pyproject.toml
    title: "Reference maturin wheel manifest with sibling stub exclusions"
  - id: bigquery-cursor
    resource: src/rs/vertebra-bigquery/src/cursor.rs
    title: "Reference PEP 249 buffered cursor implementation"
  - id: driver-common
    resource: src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig
    title: "Dialect tags and base database configuration contract"
  - id: registry
    resource: src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES
    title: "URL scheme dispatch tuple for built-in database configs"
  - id: wheel-builder
    resource: tools/scripts/build_ci_wheels.py
    title: "CI wheel and sdist build and verification runner"
  - id: storage-verify
    resource: tools/scripts/verify_storage_wheel.py
    title: "Companion wheel, sdist, and isolated venv verifier"
  - id: adr-004
    resource: .agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "Optional driver wheels and shared-memory capsule ownership"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native PEP 249 cursors and connection-scoped broker leases"
tags:
  - databricks
  - database
  - drivers
  - pyo3
  - arrow
  - rest
  - thrift
---

# Native Databricks SQL Driver Wheel

<!-- truth: start -->
- Users install `vertebra-core[databricks]` to get the pure-Rust `vertebra._databricks` extension with `gil_used = false` and zero C or ODBC dependencies [^root-spec] [^adr-004].
- `vertebra-databricks` reuses workspace `reqwest` `0.13` (`rustls` + `aws_lc_rs`), `arrow-ipc = "=60.1.0"`, `arrow-schema = "=60.2.0"`, and `lz4_flex` `0.14` with zero normal `ring` edges [^cargo-workspace] [^db-lib].
- SQL warehouse paths (`/sql/1.0/endpoints/<id>`, `/sql/1.0/warehouses/<id>`) route to Statement Execution REST API v2.0 with `EXTERNAL_LINKS` + `ARROW_STREAM` + `result_compression = "LZ4_FRAME"` and `INLINE` (`JSON_ARRAY`) fallback up to `25 MiB` [^root-spec].
- Cluster HTTP paths (`/sql/protocolv1/o/<org_id>/<cluster_id>`) route to clean-room HiveServer2 Thrift (`TBinaryProtocol`, `SPARK_CLI_SERVICE_PROTOCOL_V7 = 42247` on field `1282`) over HTTP [^root-spec].
- Presigned cloud storage link downloads use a dedicated HTTP client that never sends or forwards `Authorization` headers across redirects [^root-spec].
- `DatabricksConfig` claims `DATABRICKS_DIALECT_TAG = 13` and URL scheme `databricks` in `REGISTERED_CONFIG_TYPES` [^driver-common] [^registry].
- `SyncDatabricksCursor`, `AsyncDatabricksCursor`, and single-call methods (`fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml`) share one Rust statement runner and release broker leases through `LeaseGuard` [^adr-006].
- `t01` fixes the stale line-36 doc comment in `src/rs/vertebra-db/src/connection.rs` from `ring` to `aws-lc-rs` [^db-connection].
<!-- truth: end -->

## 1. Specification, Context & Provenance

Python callers can query Databricks SQL warehouses and interactive clusters through `vertebra-core[databricks]` without installing external ODBC or vendor connector dependencies [^research-dossier] [^root-spec]. The wheel targets Python `3.12` through `3.15`, including free-threaded `3.14t` and `3.15t` interpreters.

### 1.1 Chapter Scope & Non-Goals

This chapter delivers the first companion driver wheel in `native-drivers-expansion`:

- Fix the stale TLS crypto provider doc comment in `src/rs/vertebra-db/src/connection.rs` line 36 (`REQ-16`) [^db-connection].
- Add the Rust crate `src/rs/vertebra-databricks/` compiling to `vertebra._databricks` (`gil_used = false`) [^bigquery-crate].
- Implement Statement Execution REST API v2.0 (`REQ-10`, `REQ-11`) and HiveServer2 Thrift over HTTP (`REQ-12`).
- Ship the fail-loud PEP 561 stub at `src/py/vertebra/_databricks.pyi`.
- Add `src/py/vertebra/db/adapters/databricks/` (`auth.py`, `config.py`, `core.py`, `_sync.py`, `_async.py`, `driver.py`, `__init__.py`) with Python token resolution (`REQ-13`, `REQ-14`).
- Add `hyper` loopback REST and Thrift integration tests plus opt-in live warehouse tests (`REQ-15`).
- Wire `vertebra-databricks` into shared packaging, wheel-isolation checks, CI, release workflows, registry, conformance metadata, review routing, and docs (`REQ-01`..`REQ-06`).

Non-goals remain in later chapters or follow-up specs: MongoDB (`ch02-mongodb`), Db2 (`ch03-db2`), SAP ASE (`ch04-sybase`), and SQLSpec or framework store adapters. No Docker container exists for Databricks, so `src/py/tests/conftest.py` requires zero edits in this chapter.

### 1.2 Code Analysis & Seam Summary

| Area | Files Examined | Public Seam and Dependency Category |
| --- | --- | --- |
| Workspace deps | `src/rs/Cargo.toml:1-95` | Workspace `reqwest` `0.13`, `arrow-ipc = "=60.1.0"`, `lz4_flex` `0.14`, `rustls` (`aws_lc_rs`) |
| TLS doc bug | `src/rs/vertebra-db/src/connection.rs:36-37` | `pub use crate::install_rustls_provider` stale `ring` doc comment |
| Shared DB crate | `src/rs/vertebra-db/src/lib.rs:49-100` | `install_rustls_provider`, `ShmArrowStreamWriter`, `LeaseGuard`, `py_errors`, `py_cursor`, `py_async` |
| Reference crate | `src/rs/vertebra-bigquery/Cargo.toml:1-46` | Companion `cdylib`+`rlib` manifest layout (`_bigquery`) |
| Wheel manifest | `src/rs/vertebra-bigquery/pyproject.toml:1-60` | `vertebra-core==0.10.0` pin and sibling `.pyi` exclusion list |
| Native cursors | `src/rs/vertebra-bigquery/src/cursor.rs:1-120` | `BufferedCursorState` and `build_description_7tuple` reuse |
| Dialect tags | `src/py/vertebra/db/driver/_common.py:42-113` | `DATAFUSION_DIALECT_TAG = 12`, next tag `DATABRICKS_DIALECT_TAG = 13` |
| URL registry | `src/py/vertebra/db/registry.py:67-120` | `AnyDatabaseConfig`, `AnyDatabaseDriver`, `AnySyncDatabaseDriver`, `REGISTERED_CONFIG_TYPES` |
| Wheel checks | `tools/scripts/verify_storage_wheel.py:22-144` | `CompanionPackage` and `COMPANION_SPECS` wheel + sdist + venv probe |
| CI wheel stage | `tools/scripts/build_ci_wheels.py:50-80` | `COMPANION_PACKAGES` and `SDIST_VERIFIED_PACKAGES` |
| Conformance | `src/py/tests/integration/db/test_driver_conformance.py:508-540` | `EngineConformanceSpec` env-DSN live warehouse pattern (`bigquery`) |

All repository inspection reflects commit `1e737c47` [^root-spec]. Outbound `reqwest` HTTPS clients keep library TLS defaults rather than `tls_profile`, matching `database-driver-limitations.md`.

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirement Mapping

This chapter satisfies shared requirements `REQ-01` through `REQ-06` for Databricks and engine requirements `REQ-10` through `REQ-16` from the root specification [^root-spec].

### 2.2 Rust Crate Layout (`src/rs/vertebra-databricks/`)

- `Cargo.toml`: `name = "vertebra-databricks"`, `[lib] name = "_databricks"`, `crate-type = ["cdylib", "rlib"]`, `extension-module = ["pyo3/extension-module"]`. Depends on `vertebra-db` features `["arrow-shm", "pyo3", "rustls-provider"]` only (no `gcp` or `google-cloud-*`).
- `pyproject.toml`: Pins `vertebra-core==0.10.0`, includes only `vertebra/_databricks.pyi`, and excludes `.py`, `.so`, `py.typed`, and all 13 sibling `.pyi` files [^bigquery-pyproject].
- `src/errors.rs`: `DatabricksError` enum mapped via `vertebra_db::py_errors::resolve_db_exceptions` to canonical `vertebra._vertebra` exception classes (`OperationalError`, `ConnectionFailure`, `QueryCancelledError`, `ProgrammingError`, `DataError`, `IntegrityError`, `InterfaceError`, `DatabaseError`). Attaches `http_status`, `error_code`, `statement_id`, `sqlstate`, and `is_transient`. Redacts bearer tokens and presigned query signature values from error strings.
- `src/token.rs`: `TokenSource` supporting static bearer tokens and Python callbacks (`Callable[[bool], str]`). Runs callbacks inside `tokio::task::spawn_blocking` using `Python::attach` without holding any Rust lock across Python execution.
- `src/codec.rs`: Statement Execution REST v2.0 request/response structs, `HttpPathTarget::parse`, SQL-aware positional `?` to synthetic `:vtb_p<n>` rewriter for REST v2.0, inline `JSON_ARRAY` cell decoding, parameter JSON decoding, and `MAX_INLINE_BYTES = 26_214_400` (`25 MiB`).
- `src/arrow_ipc.rs`: `LZ4_FRAME` decompression via `lz4_flex::frame::FrameDecoder`, `next_databricks_shm_name()` (`/vtb-dbx-*`), `write_arrow_chunks_to_shm` via `ShmArrowStreamWriter`, zero-row schema preservation (`Schema` + `ARROW_IPC_EOS_MARKER`), and `arrow_stream_to_rows`.
- `src/rest_client.rs`: Statement Execution REST API v2.0 client using two `reqwest::Client` instances. One client handles authenticated warehouse calls. The second handles presigned cloud storage downloads and strips `Authorization` on every redirect hop. Supports `POST /api/2.0/sql/statements`, `wait_timeout` (`0s` or `5s`..`50s`, default `30s`), `on_wait_timeout = "CONTINUE"`, `result_compression = "LZ4_FRAME"`, and exponential polling (`100ms` to `2s`). Drives decompression from response `manifest.result_compression`, downloads all `external_links` blobs per chunk, follows `next_chunk_internal_link` / `next_chunk_index`, handles `POST .../cancel`, `INLINE` (`JSON_ARRAY`) fallback up to `25 MiB`, and one `401` refresh retry.
- `src/thrift_proto.rs` & `src/thrift_types.rs`: Clean-room Thrift `TBinaryProtocol` (strict version header `0x80010000`, recursion depth limit `64`, frame byte limit `256 MiB`) and `TCLIService` RPC structs using `SPARK_CLI_SERVICE_PROTOCOL_V7: i64 = 42247` (`0xA507`) on `client_protocol_i64` field `1282` (`OpenSession`, `CloseSession`, `ExecuteStatement` with `TSparkParameter` field `1288`, `GetOperationStatus`, `GetResultSetMetadata`, `FetchResults`, `CancelOperation`, `CloseOperation`).
- `src/thrift_client.rs`: HiveServer2 Thrift over HTTP client posting `application/x-thrift` frames to `https://<host><http_path>` with lazy session reuse, `TSparkArrowBatch`, `TSparkArrowResultLink` (Cloud Fetch via unauthenticated downloader), optional `LZ4_FRAME` decompression, columnar `TColumn` fallback, and single `401` token-refresh retry.
- `src/client.rs`: Unified `DatabricksClient` facade and single statement runner dispatching warehouse paths to REST and cluster paths to Thrift. Calls `vertebra_db::install_rustls_provider()`, tracks `active_statement_id` for `cancel()`, and owns `Option<LeaseGuard>` for connection-scoped broker leases [^adr-006].
- `src/cursor.rs`: `PySyncDatabricksCursor` (`SyncDatabricksCursor`) and `PyAsyncDatabricksCursor` (`AsyncDatabricksCursor`) wrapping `BufferedCursorState` and sharing `DatabricksClient`'s single statement runner [^bigquery-cursor] [^adr-006].
- `src/lib.rs`: `#[pymodule(gil_used = false)] pub fn _databricks` using `DATABRICKS_COMPLETION_DRAINER_ATTR = "_vertebra_databricks_completion_drainer"`. Exposes `__version__`, `FREE_THREADED`, `GIL_USED`, `SyncDatabricksClient`, `AsyncDatabricksClient`, `SyncDatabricksCursor`, and `AsyncDatabricksCursor`.

### 2.3 Python Token Provider & Adapter Layout (`src/py/vertebra/db/adapters/databricks/`)

- `auth.py`: `DatabricksTokenProvider` resolves bearer tokens in precedence order: custom callback, explicit PAT (`token`), OAuth 2.0 client credentials, environment variables, INI config file, and explicit CLI commands. OAuth calls `POST https://<host>/oidc/v1/token` (`grant_type=client_credentials`, `scope=all-apis`) with a thread-safe `60 s` refresh cache. Config parsing reads `~/.databrickscfg` profiles via `configparser`. CLI commands (`databricks`, `az`, `gcloud`) run with `shell=False` and kill the process group after `cli_timeout_s = 15.0`. Exposes `make_callback() -> Callable[[bool], str]`.
- `config.py`: `DatabricksConfig(BaseDatabaseConfig, frozen=True, gc=False)` with `DATABRICKS_DIALECT_TAG = 13`, `url_schemes = ("databricks",)`, `from_url()`, and `pool_key()` hashing any static secret with SHA-256.
- `core.py`: `DatabricksCore` building native clients via `ensure_module("vertebra._databricks", package="vertebra-core[databricks]", extra="databricks")`, encoding positional `?` and named `:name` parameters to JSON, and normalizing metadata.
- `_sync.py` & `_async.py`: `SyncDatabricksDriver` and `AsyncDatabricksDriver` exposing `connect`, `close`, `cursor`, `execute`, `execute_dml`, `execute_with_description`, `fetch_rows`, `fetch_dicts`, `fetch_value`, `select_to_arrow`, and `cancel`. Both attach connection-scoped checkout broker leases via `client.attach_lease(...)`.
- `driver.py` & `__init__.py`: Thin re-export module and `lazy_exports` package root.

### 2.4 Workspace Member Registration Note

`t03` adds `"vertebra-databricks"` to `src/rs/Cargo.toml` early because Cargo rejects `workspace = true` inheritance for unlisted crates. Registering it once in `t03` allows every subsequent Rust worksheet (`t04`..`t12`) to run real `cargo test -p vertebra-databricks` verification. All other shared files chain sequentially near the end of the chapter.

### 2.5 Non-Goals / Out-of-Scope

- SQLSpec, ADK, Litestar, SQLAlchemy dialect, and events store extensions for Databricks.
- Unity Catalog volume file upload/download APIs beyond SQL query presigned result links.
- Cloud object-storage staging helpers or agent `ToolProvider` classes.
- Interactive OAuth U2M browser login flows.

### 2.6 Failure Modes / Invariants

- **Credential leakage on presigned links:** The download `reqwest::Client` never attaches `Authorization`, filters any case-insensitive `authorization` key from link `http_headers`, and strips `Authorization` on all 3xx redirects.
- **Token leakage in errors or pool keys:** Error formatters redact `Bearer ` headers and query signature fields (`X-Amz-Signature`, `sig`, `X-Goog-Signature`). `pool_key()` stores only a SHA-256 digest of static secrets.
- **Mixed TLS crypto providers:** `cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-databricks -i ring` must return zero matches.
- **Hung CLI auth subprocesses:** CLI commands enforce `cli_timeout_s` with `shell=False` and terminate the child process group on timeout.
- **Malformed Thrift frames:** `thrift_proto.rs` enforces recursion depth `<= 64` and per-frame length `<= 256 MiB` before allocating buffers.
- **Zero-row Arrow schema loss:** Empty REST or Thrift result sets still write a valid Arrow IPC `Schema` frame plus EOS marker into `ShmRegion`.
- **Early cursor drop or task cancellation:** Dropping `ArrowCursor` invokes the `ShmCapsule` cleanup callback, aborting an async query issues server-side cancel, and dropping a client triggers `LeaseGuard`.
- **Sibling wheel stub leaks:** All 12 existing companion `pyproject.toml` files exclude `**/py/vertebra/_databricks.pyi`, and root `pyproject.toml` excludes `src/py/vertebra/_databricks.pyi` from the core wheel.

## 3. Documentation & OKF Knowledge Plan

- Add `src/rs/vertebra-databricks/README.md` with PyPI install and compatibility notes (`t03`).
- Document `vertebra._databricks` in `docs/reference/native-stubs/index.md` (`t26`) and `docs/reference/native-stubs/data.md` (`t27`).
- Add `src/rs/vertebra-databricks/**` and `src/py/vertebra/_databricks.pyi` to `.agents/skills/review-core/references/areas.toml` (`t26`).
- Update crate list, `make dev`, stubtest count (`14`), and `databricks-test` / `databricks-wheel-check` entries in `AGENTS.md` (`t26`).
- Update OKF knowledge chapters (`database-drivers-and-dialers.md` and `adr-004`) during full spec closeout after `ch04-sybase`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Owning Tasks | Target Seam / File | Verification |
| --- | --- | --- | --- |
| REQ-01 | `t02`, `t03`, `t18`, `t19`, `t20`, `t21`–`t24`, `t25` | `vertebra-databricks/pyproject.toml`, sibling manifests, `verify_storage_wheel.py` | `make databricks-wheel-check` and `test_optional_driver_wheels.py` |
| REQ-02 | `t11`, `t12` | `vertebra-databricks/src/lib.rs`, `src/cursor.rs` | `GIL_USED is False` assertion and threaded pytest |
| REQ-03 | `t04`, `t06`, `t12`, `t15`, `t16` | `src/errors.rs`, `src/arrow_ipc.rs`, `ShmCapsule` | Exception identity, redaction, and SHM cleanup tests |
| REQ-04 | `t14`, `t17`, `t18` | `_common.py`, `driver/__init__.py`, `config.py`, `registry.py` | `DATABRICKS_DIALECT_TAG == 13` and `from_url()` dispatch tests |
| REQ-05 | `t03`, `t12`, `t18`, `t19`, `t20`, `t25`, `t26`, `t27` | `_databricks.pyi`, `pyproject.toml`, `Makefile`, CI, docs | `mypy.stubtest`, `check_extras.py`, `check_package_metadata.py` |
| REQ-06 | `t02`, `t03`, `t10` | `vertebra-databricks/Cargo.toml`, `src/client.rs` | `cargo tree -p vertebra-databricks -i ring` empty |
| REQ-10 | `t05`, `t07`, `t10` | `src/codec.rs`, `src/rest_client.rs`, `src/client.rs` | `databricks_rest_tests.rs` submit, poll, timeout, cancel |
| REQ-11 | `t05`, `t06`, `t07` | `src/arrow_ipc.rs`, `src/rest_client.rs` | `EXTERNAL_LINKS`, `LZ4_FRAME`, `INLINE`, stripped `Authorization` |
| REQ-12 | `t05`, `t08`, `t09`, `t10` | `src/thrift_proto.rs`, `src/thrift_types.rs`, `src/thrift_client.rs` | `databricks_thrift_tests.rs` cluster path and binary frames |
| REQ-13 | `t04`, `t13`, `t14` | `src/token.rs`, `adapters/databricks/auth.py` | PAT, OAuth `/oidc/v1/token`, env/file, CLI timeout tests |
| REQ-14 | `t10`, `t11`, `t12`, `t14`, `t15`, `t16`, `t17` | Cursors, single-call methods, `Sync/AsyncDatabricksDriver` | Shared runner, PEP 249 cursor, and `LeaseGuard` tests |
| REQ-15 | `t07`, `t09`, `t25` | `databricks_rest_tests.rs`, `databricks_thrift_tests.rs`, `test_databricks_live.py` | `cargo test` loopback suites and opt-in live warehouse test |
| REQ-16 | `t01` | `src/rs/vertebra-db/src/connection.rs:36` | Doc comment assertion and `cargo test -p vertebra-db` |

## 5. Implementation Plan

- [ ] t01 — Fix stale TLS doc comment in `vertebra-db` (`tasks/t01-fix-tls-doc-comment.md`)
- [ ] t02 — Create `vertebra-databricks` crate manifests (`tasks/t02-crate-manifests.md`)
- [ ] t03 — Register workspace member and crate root (`tasks/t03-workspace-member-and-root.md`)
- [ ] t04 — Implement error mapping and token callback bridge (`tasks/t04-errors-and-token-bridge.md`)
- [ ] t05 — Implement REST v2.0 models, path router, and JSON codec (`tasks/t05-rest-codec-and-path-router.md`)
- [ ] t06 — Implement Arrow IPC framing, LZ4_FRAME decompression, and SHM writer (`tasks/t06-arrow-ipc-and-lz4-shm.md`)
- [ ] t07 — Implement Statement Execution REST v2.0 client and loopback tests (`tasks/t07-rest-statement-client.md`)
- [ ] t08 — Implement Thrift TBinaryProtocol primitives and TCLIService types (`tasks/t08-thrift-binary-protocol.md`)
- [ ] t09 — Implement HiveServer2 Thrift over HTTP client and loopback tests (`tasks/t09-thrift-http-client.md`)
- [ ] t10 — Implement unified `DatabricksClient` facade and statement runner (`tasks/t10-unified-client-facade.md`)
- [ ] t11 — Implement native PEP 249 sync and async cursors (`tasks/t11-native-pep249-cursors.md`)
- [ ] t12 — Implement PyO3 `_databricks` module and PEP 561 type stub (`tasks/t12-pyo3-module-and-stub.md`)
- [ ] t13 — Implement Python bearer-token provider and CLI timeout tests (`tasks/t13-python-token-provider.md`)
- [ ] t14 — Add `DATABRICKS_DIALECT_TAG`, `DatabricksConfig`, and `DatabricksCore` (`tasks/t14-config-core-and-dialect-tag.md`)
- [ ] t15 — Implement `SyncDatabricksDriver` and unit tests (`tasks/t15-sync-databricks-driver.md`)
- [ ] t16 — Implement `AsyncDatabricksDriver` and unit tests (`tasks/t16-async-databricks-driver.md`)
- [ ] t17 — Export adapter package and register `DatabricksConfig` (`tasks/t17-adapter-exports-and-registry.md`)
- [ ] t18 — Re-export dialect tag and wire root `pyproject.toml` (`tasks/t18-driver-init-and-root-pyproject.md`)
- [ ] t19 — Wire wheel verification scripts and `Makefile` targets (`tasks/t19-wheel-scripts-and-makefile.md`)
- [ ] t20 — Wire `databricks` into CI and release workflows (`tasks/t20-ci-and-release-workflows.md`)
- [ ] t21 — Exclude `_databricks.pyi` in sibling manifests (group A) (`tasks/t21-sibling-excludes-group-a.md`)
- [ ] t22 — Exclude `_databricks.pyi` in sibling manifests (group B) (`tasks/t22-sibling-excludes-group-b.md`)
- [ ] t23 — Exclude `_databricks.pyi` in sibling manifests (group C) (`tasks/t23-sibling-excludes-group-c.md`)
- [ ] t24 — Exclude `_databricks.pyi` in sibling manifests (group D) (`tasks/t24-sibling-excludes-group-d.md`)
- [ ] t25 — Wire wheel isolation, conformance spec, and opt-in live tests (`tasks/t25-wheel-and-conformance-tests.md`)
- [ ] t26 — Update review areas, stub index, and `AGENTS.md` (`tasks/t26-review-areas-and-docs.md`)
- [ ] t27 — Document `vertebra._databricks` in native stubs data reference (`tasks/t27-native-stubs-data-doc.md`)

### Parallelism Summary

- **Step 1:** `t01`, `t02`, and `t13` run concurrently with separate files.
- **Rust chain:** `t03` -> `t04` -> `t05` -> `t06` -> `t07` -> `t08` -> `t09` -> `t10` -> `t11` -> `t12` (each compiles cleanly against `src/lib.rs`).
- **After `t12`:** Sibling manifest tasks `t21`, `t22`, `t23`, and `t24` run in parallel alongside the Python adapter track (`t14`).
- **After `t14`:** `t15` (sync driver) and `t16` (async driver) run concurrently.
- **Shared wiring tail:** `t17` -> `t18` -> `t19` -> `t20` -> `t25` -> (`t26`, `t27` in parallel).

## 6. Current State & Remaining Plan Snapshot

- **Status / State:** `draft` / `planned` (`planning_status: complete`, `plan_revision: 2`, `plan_commit: 1e737c47`, `last_reviewed_commit: 1e737c47`).
- **Completed Tasks:** `0` of `27`.
- **Next Ready Tasks:** `ch01-databricks:t01`, `ch01-databricks:t02`, `ch01-databricks:t13`.
- **Check Command (after chapter completion):** `make databricks-test && make databricks-wheel-check && make lint-all`.

[^research-dossier]: `.agents/bundles/research/native-drivers-for-remaining-engines_20261205.md` — Feasibility study for pure-Rust driver wheels.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Root multi-chapter specification for four native driver wheels.
[^cargo-workspace]: `src/rs/Cargo.toml` — Workspace members and pinned `reqwest`, `arrow-ipc`, and `lz4_flex` dependencies.
[^db-connection]: `src/rs/vertebra-db/src/connection.rs` — Shared transport module with stale TLS comment on line 36.
[^db-lib]: `src/rs/vertebra-db/src/lib.rs` — Process-default `aws-lc-rs` crypto provider installer and shared modules.
[^bigquery-crate]: `src/rs/vertebra-bigquery/Cargo.toml` — Reference HTTP and Arrow IPC companion crate manifest.
[^bigquery-pyproject]: `src/rs/vertebra-bigquery/pyproject.toml` — Reference `maturin` wheel manifest and sibling stub exclusions.
[^bigquery-cursor]: `src/rs/vertebra-bigquery/src/cursor.rs` — Reference PEP 249 buffered cursor implementation.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig` — Dialect tags and base database configuration.
[^registry]: `src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES` — Configuration class tuple for URL dispatch.
[^wheel-builder]: `tools/scripts/build_ci_wheels.py` — CI wheel packaging and standalone archive isolation verifier.
[^storage-verify]: `tools/scripts/verify_storage_wheel.py` — Companion wheel, sdist, and isolated venv verifier.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Optional driver wheel boundaries and `ShmCapsule` ownership.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native PEP 249 cursor and broker lease rules.
