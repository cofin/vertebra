---
type: Spec
flow_id: native-driver-databricks
title: "Native Databricks SQL Driver Wheel"
description: "Deliver the optional pure-Rust vertebra-databricks PyO3 companion wheel with REST v2.0, HiveServer2 Thrift over HTTP, Arrow SHM cursors, and Python adapters."
status: stable
state: planned
has_chapters: false
planning_quality: standard
planning_degraded_reason: null
plan_revision: 4
plan_commit: a75234db
state_revision: 1
current_task: "t02"
last_verified_checkpoint: null
last_reviewed_commit: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-08T02:15:00Z"
generated: { by: flow/0.36.0, at: "2026-12-06T03:45:00Z" }
verified: []
sources:
  - id: research-dossier
    resource: .agents/bundles/specs/native-driver-databricks/research/native-drivers-for-remaining-engines_20261205.md
    title: "Feasibility dossier for pure-Rust driver wheels"
  - id: cleanup-spec
    resource: .agents/bundles/product/product-guidelines.md
    title: "Pre-release debt cleanup specification establishing post-cleanup layout, typing, and lint contracts"
  - id: cleanup-wheels
    resource: tools/scripts/verify_wheels.py
    title: "Consolidated table-driven verify_wheels.py and Makefile WHEEL_PACKAGES contract"
  - id: cleanup-packaging
    resource: src/py/tests/unit/build/packaging/test_extension_wheels.py
    title: "Post-cleanup packaging test layout under unit/build/packaging/test_extension_wheels.py"
  - id: cargo-workspace
    resource: src/rs/Cargo.toml
    title: "Rust workspace members and pinned reqwest, arrow-ipc, and lz4_flex dependencies"
  - id: db-lib
    resource: src/rs/vertebra-db/src/lib.rs
    title: "Shared aws-lc-rs rustls provider installer and re-exports"
  - id: db-py-cursor
    resource: src/rs/vertebra-db/src/py_cursor.rs
    title: "Shared BufferedCursorState and build_description_7tuple"
  - id: bigquery-crate
    resource: src/rs/vertebra-bigquery/Cargo.toml
    title: "Reference HTTP and Arrow IPC companion crate manifest"
  - id: bigquery-pyproject
    resource: src/rs/vertebra-bigquery/pyproject.toml
    title: "Reference maturin wheel manifest with sibling stub exclusions"
  - id: bigquery-cursor
    resource: src/rs/vertebra-bigquery/src/cursor.rs
    title: "Reference PEP 249 cursor wrapper over BufferedCursorState"
  - id: driver-common
    resource: src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig
    title: "Dialect tags and base database configuration contract"
  - id: registry
    resource: src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES
    title: "URL scheme dispatch tuple for built-in database configs"
  - id: wheel-builder
    resource: tools/scripts/build_ci_wheels.py
    title: "CI wheel and sdist build and verification runner"
  - id: tcliservice-idl
    resource: https://github.com/databricks/databricks-sql-python/blob/main/src/databricks/sql/thrift_api/TCLIService/ttypes.py
    title: "Databricks TCLIService Thrift types used for field ids"
  - id: statement-api
    resource: https://docs.databricks.com/api/workspace/statementexecution
    title: "Databricks Statement Execution API reference"
  - id: adr-004
    resource: .agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "Optional driver wheels and shared-memory capsule ownership"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native PEP 249 cursors and connection-scoped broker leases"
  - id: release-workflow
    resource: .github/workflows/release.yaml
    title: "Per-package PyPI OIDC Trusted Publisher matrix"
  - id: pypi-warehouse-github-oidc
    resource: https://github.com/pypi/warehouse/blob/main/warehouse/oidc/models/github.py
    title: "PendingGitHubPublisher uniqueness constraint across owner, repo, workflow, and environment"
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
- Users install `vertebra-core[databricks]` to get the pure-Rust `vertebra._databricks` extension with `gil_used = false`, `#[pyclass(frozen, immutable_type, module = "vertebra._databricks")]` on every pyclass, and no C or ODBC dependencies [^adr-004].
- The wheel pins `vertebra-core==<current>`, where `<current>` is `[tool.bumpversion].current_version` in root `pyproject.toml`, and inherits `[lints] workspace = true` [^bigquery-pyproject] [^cleanup-spec].
- `vertebra-databricks` reuses workspace `reqwest` `0.13` (`rustls` + `aws_lc_rs`), `arrow-ipc = "=60.1.0"`, `arrow-schema = "=60.2.0"`, `lz4_flex` `0.14`, and `futures-util`, with no normal `ring` edges [^cargo-workspace] [^db-lib].
- SQL warehouse paths (`/sql/1.0/endpoints/<id>`, `/sql/1.0/warehouses/<id>`) use Statement Execution REST API v2.0 with `EXTERNAL_LINKS` + `ARROW_STREAM`, plus `INLINE` + `JSON_ARRAY` [^statement-api].
- The REST client sends `result_compression = "LZ4_FRAME"` and retries once without it on an HTTP `400` naming the field [^statement-api].
- Cluster paths (`/sql/protocolv1/o/<org_id>/<cluster_id>`) use clean-room HiveServer2 Thrift (`TBinaryProtocol`) over HTTP, including bound `TSparkParameter` values [^tcliservice-idl].
- `RestStatementClient` and `ThriftHttpClient` each reuse one pooled `PresignedDownloader` that never sends `Authorization` (including across redirects), prefetching up to 4 chunks concurrently and streaming decompressed IPC batches directly into `ShmArrowStreamWriter`.
- `TokenSource::Callback` caches `(token, expires_at)` in Rust and calls `spawn_blocking` + `Python::attach` only on cache miss, near-expiry, or `force_refresh=true`.
- `DatabricksConfig` claims `DATABRICKS_DIALECT_TAG = 13` and URL scheme `databricks`, types `broker` without `Any`, and `SyncDatabricksDriver`/`AsyncDatabricksDriver` inherit shared non-I/O members from `_DatabricksDriverBase` [^driver-common] [^registry] [^cleanup-spec].
- Cursors and single-call methods share one Rust statement runner, hoist `LeaseSlot` and `run_sync_with_completion_queue` into `vertebra-db`, reuse `vertebra-db` cursor/bytes/Arrow helpers, and recover poisoned `std::sync::Mutex` locks via `PoisonError::into_inner` [^adr-006] [^cleanup-spec].
<!-- truth: end -->

## 1. Specification, Context & Provenance

Python callers query Databricks SQL warehouses and interactive clusters through `vertebra-core[databricks]` without ODBC or vendor connector packages [^research-dossier]. The wheel targets Python `3.12` through `3.15`, including free-threaded `3.14t` and `3.15t`. This chapter executes after `release-debt-cleanup` completes, targeting post-cleanup Rust helpers, Python module layout, consolidated wheel verification, variable-driven Makefile recipes, and mirrored unit test paths [^cleanup-spec].

### 1.1 Scope

- Add the Rust crate `src/rs/vertebra-databricks/` compiling to `vertebra._databricks` (`gil_used = false`, `[lints] workspace = true`) [^bigquery-crate].
- Implement Statement Execution REST API v2.0 (`REQ-10`, `REQ-11`) and HiveServer2 Thrift over HTTP (`REQ-12`).
- Hoist `LeaseSlot` (`vertebra_db::lease_guard`) and `run_sync_with_completion_queue` (`vertebra_db::py_async`) into `vertebra-db` for reuse across `ch01`, `ch03`, and `ch04`.
- Ship the fail-loud PEP 561 stub `src/py/vertebra/_databricks.pyi`.
- Add `src/py/vertebra/db/adapters/databricks/` with Python token resolution (`REQ-13`, `REQ-14`) and shared `_base.py` non-I/O driver mixin.
- Add `hyper` loopback REST and Thrift tests, mirrored unit tests under `src/py/tests/unit/db/adapters/databricks/`, and opt-in live warehouse/cluster tests (`REQ-15`).
- Wire the wheel into packaging, `tools/scripts/verify_wheels.py`, Makefile variables, CI, release, registry, conformance, review routing, and docs (`REQ-01`..`REQ-06`).

No Docker image exists for Databricks, so `src/py/tests/conftest.py` stays unchanged. The stale TLS doc comment in `src/rs/vertebra-db/src/connection.rs:36` is fixed upstream in `release-debt-cleanup` (`ch09-rust-drivers:t20`).

### 1.2 Code Analysis & Seam Summary

| Area | Files Examined | Public Seam |
| --- | --- | --- |
| Workspace deps | `src/rs/Cargo.toml:1-116` | Workspace `reqwest`, `arrow-*`, `lz4_flex`, `futures-util`, `rustls` (`aws_lc_rs`), `[workspace.lints]` |
| Shared DB crate | `src/rs/vertebra-db/src/lib.rs:19-113` | `install_rustls_provider`, `ShmArrowStreamWriter`, `LeaseGuard`, `LeaseSlot`, `arrow_ffi`, `py_errors`, `py_bytes`, `py_cursor`, `py_async` |
| Error resolver | `src/rs/vertebra-db/src/py_errors.rs:11-32`, `218-280` | `DbPyExceptionTypes`, `resolve_db_exceptions`, `instantiate_db_exc` |
| Cursor state | `src/rs/vertebra-db/src/py_cursor.rs:78-241` | `BufferedCursorState`, `lock_state`, `BufferedExecutingGuard`, `CursorResultState`, `AttachingExecutingGuard`, `build_description_7tuple` [^db-py-cursor] |
| SHM writer | `src/rs/vertebra-db/src/arrow_shm.rs:268-440`, `py_broker.rs:9-25` | `ShmArrowStreamWriter`, `next_shm_name`, `FREE_THREADED` |
| Reference crate | `src/rs/vertebra-bigquery/Cargo.toml:1-46`, `pyproject.toml:1-60` | Companion manifest and sibling stub exclusions |
| Reference cursor | `src/rs/vertebra-bigquery/src/cursor.rs:54-175` | `CursorState` wrapper and `store_query_result` [^bigquery-cursor] |
| Dialect tags | `src/py/vertebra/db/driver/_common.py:25-60` | Next free tag is `13`; typed `SyncBrokerLeaseSource`/`AsyncBrokerLeaseSource` seam |
| URL registry | `src/py/vertebra/db/registry.py:17-132` | `AnyDatabaseConfig`, `REGISTERED_CONFIG_TYPES` |
| Wheel checks | `tools/scripts/build_ci_wheels.py:50-80`, `tools/scripts/verify_wheels.py` | `COMPANION_SPECS`, `COMPANION_PACKAGES`, `WHEEL_PACKAGES` [^cleanup-wheels] [^wheel-builder] |
| Packaging test | `src/py/tests/unit/build/packaging/test_extension_wheels.py` | Exact-equality `other_stubs` list [^cleanup-packaging] |

Repository inspection reflects post-cleanup contracts anchored at commit `a75234db`. Outbound `reqwest` HTTPS clients keep library TLS defaults instead of `tls_profile`, matching `database-driver-limitations.md`.

## 2. Requirements, Concrete Contracts & Architecture

This chapter satisfies shared requirements `REQ-01`..`REQ-06` for Databricks and engine requirements `REQ-10`..`REQ-15`. All Rust and Python code also complies with `release-debt-cleanup` requirements `R1`, `R3`, `R5`, `R7`, `R8`, `PA-09`, and `PA-22` [^cleanup-spec].

### 2.0 Requirements

- **REQ-01 (Companion Wheel Isolation):** `src/rs/vertebra-databricks/pyproject.toml` pins `vertebra-core==<current_version>` (`0.11.0` at `a75234db`), includes only `vertebra/_databricks.pyi`, excludes `.py`, `py.typed`, and sibling `.pyi` files, and registers in `tools/scripts/verify_wheels.py` [^adr-004] [^cleanup-wheels].
- **REQ-02 (Free-Threaded Safety & Post-Cleanup Hygiene):** `#[pymodule(gil_used = false)]` marks every `#[pyclass]` `frozen, immutable_type`, drops `Py` struct prefixes, uses `[lints] workspace = true`, recovers mutex poison via `unwrap_or_else(PoisonError::into_inner)` / `vertebra_db::py_cursor::lock_state`, releases the GIL around network and decoding work, and uses a distinct event-loop drainer attribute [^adr-004] [^cleanup-spec].
- **REQ-03 (Canonical Exceptions, Shared Bases & Streaming Arrow Capsules):** Imports exception classes and `ArrowCursor` from `vertebra._vertebra` at runtime, reuses hoisted `vertebra-db` helpers (`py_cursor`, `py_bytes`, `arrow_ffi`, `LeaseSlot`, `run_sync_with_completion_queue`), and streams Arrow batches into `ShmArrowStreamWriter` without pre-allocating simultaneous `/dev/shm` regions [^adr-004]. Python adapters inherit `_DatabricksDriverBase(CommonDriverMixin[DatabricksConfig])` and type `broker` against `SyncBrokerLeaseSource | AsyncBrokerLeaseSource | None`.
- **REQ-04 (Registry & Dialect Tags):** `DatabricksConfig` lives in `config.py`, exports `from_url()` and `pool_key()`, and registers in `REGISTERED_CONFIG_TYPES` with `DATABRICKS_DIALECT_TAG = 13` [^driver-common] [^registry].
- **REQ-05 (Fail-Loud Stubs & Metadata Parity):** Passes `mypy.stubtest`, `tools/scripts/check_extras.py`, `tools/scripts/check_package_metadata.py`, and `make databricks-wheel-check` [^wheel-builder].
- **REQ-06 (TLS Provider & Strict Profile Policy):** Default builds use `rustls` with `aws_lc_rs` and carry zero normal-dependency `ring` edges; `reqwest` HTTPS keeps library TLS defaults [^db-lib].
- **REQ-10 (Statement Execution REST API v2.0):** Support `POST /api/2.0/sql/statements`, `wait_timeout`, `on_wait_timeout = "CONTINUE"`, status polling, and cancellation via `POST /api/2.0/sql/statements/{statement_id}/cancel`. Rewrite positional `?` markers (outside quotes and comments) to synthetic named `:vtb_p<n>` parameters because REST v2.0 accepts named parameters only [^statement-api].
- **REQ-11 (Result Dispositions & Presigned Links):** Support `EXTERNAL_LINKS` with `format = "ARROW_STREAM"`. Request `result_compression = "LZ4_FRAME"`; if the server answers HTTP 400 for the field, retry once without it. Decompression follows the response `manifest.result_compression` (absent means none), including multiple link blobs per chunk and `next_chunk_internal_link` / `next_chunk_index` pagination. Support `INLINE` (`format = "JSON_ARRAY"` only) fallback for results up to `25 MiB`. Strip the `Authorization` header on every presigned cloud storage URL download [^statement-api].
- **REQ-12 (HiveServer2 Thrift over HTTP):** Support cluster-style HTTP paths (`/sql/protocolv1/o/...`) via clean-room `TBinaryProtocol` over HTTP (`SPARK_CLI_SERVICE_PROTOCOL_V7 = 42247` / `0xA507` on `client_protocol_i64` field `1282`, `TSparkArrowBatch`, `TSparkArrowResultLink`, columnar `TColumn`, and bound `TSparkParameter` values) alongside SQL warehouse paths (`/sql/1.0/endpoints/<id>`) [^tcliservice-idl].
- **REQ-13 (Python Token Provider):** Accept a Python bearer-token callback with refresh support covering explicit personal access tokens, OAuth client-credentials at `/oidc/v1/token`, environment or config-file tokens, and CLI token commands with subprocess timeouts.
- **REQ-14 (SQL Cursor & Adapter Surface):** Expose `DatabricksConfig` (`DATABRICKS_DIALECT_TAG = 13`, scheme `databricks`), `SyncDatabricksDriver`, `AsyncDatabricksDriver`, `SyncDatabricksCursor`, and `AsyncDatabricksCursor`. Cursors and single-call methods (`fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml`) share one statement runner [^adr-006].
- **REQ-15 (Loopback & Live Tests):** Provide a `hyper` loopback REST and Thrift test harness plus opt-in live warehouse tests, caching `(token, expires_at)` in Rust and streaming bounded concurrent presigned/Thrift Arrow chunks directly into `ShmArrowStreamWriter`.

### 2.1 Rust Crate Layout (`src/rs/vertebra-databricks/`)

Each module task adds its own `pub mod` line to `src/lib.rs`, so the crate compiles after every task. Rust pyclass structs drop the `Py` prefix and declare `#[pyclass(name = "...", frozen, immutable_type, module = "vertebra._databricks")]`. Every `std::sync::Mutex` lock recovers poison with `.unwrap_or_else(PoisonError::into_inner)` or `vertebra_db::py_cursor::lock_state`.

| Module | Contents | Task |
| --- | --- | --- |
| `Cargo.toml`, `pyproject.toml`, `build.rs` | `[lib] name = "_databricks"`, `cdylib` + `rlib`, `[lints] workspace = true`; `vertebra-db` features `arrow-ffi`, `arrow-shm`, `pyo3`, `rustls-provider` | `t02` |
| `src/lib.rs` | Crate root, `DATABRICKS_COMPLETION_DRAINER_ATTR`, `#[pymodule(gil_used = false)]` | `t03`, `t20`, `t21` |
| `src/errors.rs` | `DatabricksError`, secret redaction, canonical exception mapping | `t04` |
| `src/token.rs` | `TokenSource` with Rust `(token, expires_at)` cache and `spawn_blocking` refresh | `t05` |
| `src/codec.rs` | Shared value types, `HttpPathTarget`, parameter JSON, positional `?` rewriter | `t06` |
| `src/rest_models.rs` | REST v2.0 serde structs, `format_wait_timeout`, inline `JSON_ARRAY` decoding | `t07` |
| `src/arrow_ipc.rs` | `LZ4_FRAME` decompression, schema mapping, direct raw IPC record-batch append into `ShmArrowStreamWriter` | `t08` |
| `src/arrow_rows.rs` | Inline rows to SHM, Arrow streams to rows reusing `vertebra_db::arrow_ffi` | `t09` |
| `src/rest_client.rs` | Submit, poll, cancel, `401` retry, `result_compression` fallback, pooled `PresignedDownloader` | `t10`, `t11` |
| `src/download.rs`, `src/rest_results.rs` | Pooled presigned downloader, 4-way concurrent prefetch streaming into SHM, `execute_raw` | `t11` |
| `src/thrift_proto.rs` | `TBinaryProtocol` reader and writer with bounds | `t12` |
| `src/thrift_types.rs` | `TCLIService` handles, status, request encoders | `t13` |
| `src/thrift_decode.rs` | Response decoders, `directResults`, `tcolumns_to_rows` | `t14` |
| `src/thrift_client.rs` | HTTP transport, session reuse, pooled `PresignedDownloader`, execute and poll | `t15` |
| `src/thrift_fetch.rs` | Result fetch loop, Arrow batches, 4-way concurrent Cloud Fetch links streaming into SHM | `t16` |
| `src/client.rs` (+ `vertebra-db/src/lease_guard.rs`) | `DatabricksClient` facade, single statement runner, hoisted `vertebra_db::LeaseSlot` | `t17` |
| `src/cursor.rs` (+ `vertebra-db/src/py_async.rs`), `src/async_cursor.rs` | `SyncDatabricksCursor`, `AsyncDatabricksCursor`, hoisted `run_sync_with_completion_queue` | `t18`, `t19` |
| `src/sync_client.rs`, `src/async_client.rs` | `SyncDatabricksClient`, `AsyncDatabricksClient` | `t20`, `t21` |

Loopback tests live in `tests/common/mod.rs` (shared `hyper` harness), `tests/databricks_rest_tests.rs`, `tests/databricks_rest_links_tests.rs`, `tests/databricks_thrift_tests.rs`, `tests/databricks_thrift_fetch_tests.rs`, and `tests/databricks_client_tests.rs`.

### 2.2 REST Contract Notes

- `wait_timeout` accepts `0s` or `5s`..`50s`. The API default is `10s`; the client default of `30s` is a client choice [^statement-api].
- `result_compression` is not in the public API reference; it comes from the `databricks-sql-python` SEA backend. Decompression follows `manifest.result_compression`, and an absent value means `NONE`.
- `INLINE` results above `25 MiB` put the statement in `FAILED`; the client surfaces that status error and never truncates.
- `http_headers` on external links is optional; when present, any `authorization` key is dropped.

### 2.3 Thrift Contract Notes

Field ids come from `TCLIService.thrift` as shipped in `databricks-sql-python` [^tcliservice-idl]. Encoder and decoder loopback tests check symmetry; the opt-in live cluster test checks them against a real server.

- `TOpenSessionReq`: `client_protocol_i64` (`1282`) `= 42247` (`SPARK_CLI_SERVICE_PROTOCOL_V7`), field `1` omitted.
- `TExecuteStatementReq`: `getDirectResults` (`1281`, `TSparkGetDirectResults`), `useArrowNativeTypes` (`1286`, `TSparkArrowTypes`), `parameters` (`1288`, `list<TSparkParameter>`).
- `TExecuteStatementResp.directResults` (`1281`) can carry operation status, result metadata, the first row set, and `closeOperation`. The client consumes the first row set once and skips `CloseOperation` when the server already closed the operation.

### 2.4 Cursor Contract

`CursorState` wraps `BufferedCursorState` from `src/rs/vertebra-db/src/py_cursor.rs:78-241` [^db-py-cursor], implements `CursorResultState`, and locks state through `vertebra_db::py_cursor::lock_state`. `describe_columns` calls `build_description_7tuple` as-is, so precision and scale are `None` in every 7-tuple. `t18` owns the exact `store_query_result` contract and hoists `run_sync_with_completion_queue` into `vertebra_db::py_async`.

### 2.5 Python Adapter Layout (`src/py/vertebra/db/adapters/databricks/`)

Every module follows R5 ordering (docstring, imports, `TYPE_CHECKING`, `__all__` sorted per `RUF022`, public, private; classes: slots, `__init__`, properties, public, private), avoids function-scoped imports (`PLC0415`), avoids `BLE001`/`S110`/`S112`, passes Pyright unnecessary-check rules, and respects complexity limits [^cleanup-spec].

| Module | Contents | Task |
| --- | --- | --- |
| `_cli.py` | `run_cli_token_command` and CLI output parsers (`databricks`, `az`, `gcloud`) | `t23` |
| `auth.py` | `DatabricksTokenProvider` (callback, PAT, OAuth M2M, env, config file, CLI) | `t24` |
| `config.py` | `DatabricksConfig` (`dialect_tag = 13`, `from_url`, `pool_key`, typed `broker`) | `t25` |
| `core.py` | `DatabricksCore` typed native client factory and parameter JSON encoder | `t26` |
| `_base.py`, `_sync.py`, `_async.py` | `_DatabricksDriverBase` non-I/O mixin, `SyncDatabricksDriver`, `AsyncDatabricksDriver` | `t27`, `t28` |
| `driver.py`, `__init__.py` | Re-exports and `lazy_exports` package root | `t29` |

### 2.6 Non-Goals / Out-of-Scope

- SQLSpec, ADK, Litestar, SQLAlchemy dialect, and events store extensions for Databricks.
- Unity Catalog volume file APIs beyond SQL result links.
- Interactive OAuth U2M browser login flows.
- MongoDB, Db2, and Sybase (`ch02`..`ch04`).

### 2.7 Failure Modes / Invariants

- **Credential leakage on presigned links:** the pooled `PresignedDownloader` never attaches `Authorization`, drops `authorization` from link headers, and follows at most `5` redirects manually.
- **Token leakage in errors or pool keys:** error text redacts `Bearer` values and URL signature parameters; `pool_key()` stores only SHA-256 digests.
- **Mixed TLS providers:** `cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-databricks -e normal -i ring` prints no `ring v` line.
- **Hung CLI auth:** CLI commands run with `shell=False` and kill the process group on timeout.
- **Malformed Thrift frames:** the reader enforces depth `<= 64` and lengths `<= 256 MiB` before allocating.
- **Zero-row schema loss:** empty REST or Thrift results still write an Arrow `Schema` frame plus EOS.
- **Early drop or cancellation:** dropping `ArrowCursor` runs the `ShmCapsule` cleanup, async task cancellation issues a server-side cancel, and dropping a client releases `LeaseSlot`.
- **Red tree between tasks:** `t33` adds the sibling stub excludes and updates both `src/py/tests/unit/build/packaging/test_extension_wheels.py` and `src/py/tests/unit/db/test_optional_driver_wheels.py` in one task [^cleanup-packaging].

### Shared Wiring & PyPI First-Release Bootstrap

Independent standalone spec (`DATABRICKS_DIALECT_TAG = 13`). Recommended sequencing before `native-driver-mongodb` (`14`), `native-driver-db2` (`15`), and `native-driver-sybase` (`16`) so shared manifests and registries update once per wheel, and because tasks `t17`/`t18` hoist shared `LeaseSlot` and `run_sync_with_completion_queue` helpers into `vertebra-db`.

Shared repository surfaces touched when landing `vertebra-databricks` (with sibling companion `src/rs/vertebra-*/pyproject.toml` files adding the stub exclusion in alphabetical order):

1. `src/rs/Cargo.toml` and `src/rs/Cargo.lock`
2. `pyproject.toml` (optional extra, editable `uv` source, wheel excludes, `[tool.bumpversion]` pins) and `uv.lock`
3. `tools/scripts/build_ci_wheels.py` and `tools/scripts/verify_wheels.py`
4. `Makefile` (`EXTENSIONS`, `WHEEL_PACKAGES`, engine test target, `db-conformance` when containerized)
5. `.github/workflows/ci.yml` (`db_code` path filter, `stubtest`, conformance matrix where containerized)
6. `.github/workflows/release.yaml` (matrix row with explicit `exports`, sdist loop, smoke check, `upload_pypi`) [^release-workflow]
7. `src/py/vertebra/db/driver/_common.py`, `src/py/vertebra/db/driver/__init__.py`, and `src/py/vertebra/db/registry.py`
8. `src/py/tests/unit/db/driver/test_contracts.py`, `src/py/tests/unit/db/test_registry.py`, `src/py/tests/unit/build/packaging/test_extension_wheels.py`, `src/py/tests/unit/test_freethreaded_gil.py`, and `src/py/tests/unit/db/test_optional_driver_wheels.py`
9. `src/py/tests/integration/db/test_driver_conformance.py` (plus `conftest.py`, `integration/conftest.py`, `integration/conformance_gate.py`, and `unit/db/test_conformance_gate.py` for containerized engines)
10. `.agents/skills/review-core/references/areas.toml`, `docs/reference/native-stubs/index.md` (`data.md`), and `AGENTS.md`

**PyPI OIDC bootstrap:** `vertebra-databricks` was available on PyPI (HTTP 404 on 2026-12-05). PyPI enforces `_pending_github_oidc_publisher_uc` on `(repository_name, repository_owner, workflow_filename, environment)` without the project name, so at most one Pending Publisher can share `(cofin, vertebra, release.yaml, pypi)` at a time [^pypi-warehouse-github-oidc]. Ship one new driver per release via a Pending Publisher (converted to a permanent Trusted Publisher on first publish), or bootstrap multiple new wheels in one release with a one-time API-token `uv publish` / `twine upload`, revoke the token, and attach the permanent Trusted Publisher on PyPI.

## 3. Documentation & OKF Knowledge Plan

- `t03` adds `src/rs/vertebra-databricks/README.md`.
- `t35` updates `.agents/skills/review-core/references/areas.toml`, `docs/reference/native-stubs/index.md`, `docs/reference/native-stubs/data.md`, and `AGENTS.md`.
- Spec closeout after `ch04-sybase` refreshes `database-drivers-and-dialers.md` and `adr-004`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Owning Tasks | Verification |
| --- | --- | --- |
| REQ-01 | `t02`, `t03`, `t30`, `t31`, `t32`, `t33`, `t34` | Manifest version assert, packaging tests, `make databricks-wheel-check` at finish |
| REQ-02 | `t18`..`t22`, `t34` | `GIL_USED is False`, `immutable_type` free-threading test ids |
| REQ-03 | `t04`, `t08`, `t09`, `t21`, `t22`, `t27`, `t28` | Exception identity, redaction, SHM cleanup tests |
| REQ-04 | `t25`, `t29`, `t30` | Dialect tag, `from_url`, registry tests |
| REQ-05 | `t03`, `t21`, `t30`, `t31`, `t32`, `t35` | `mypy.stubtest`, `check_extras.py`, `check_package_metadata.py` |
| REQ-06 | `t02`, `t03`, `t17` | `cargo tree ... -e normal -i ring` has no `ring v` line |
| REQ-10 | `t06`, `t07`, `t10`, `t17` | REST submit, poll, timeout, cancel loopback tests |
| REQ-11 | `t07`, `t08`, `t09`, `t11` | `EXTERNAL_LINKS`, `LZ4_FRAME`, `INLINE`, stripped `Authorization`, streaming SHM |
| REQ-12 | `t06`, `t12`..`t17` | Thrift encoder, decoder, client, and fetch loopback tests |
| REQ-13 | `t05`, `t23`, `t24`, `t26` | PAT, OAuth, env, config file, CLI timeout, Rust token cache tests |
| REQ-14 | `t17`..`t22`, `t25`..`t29` | Shared runner, `_base.py`, cursor, driver, and lease tests |
| REQ-15 | `t10`, `t11`, `t15`, `t16`, `t17`, `t34` | `cargo test` loopback suites and opt-in live tests |

## 5. Implementation Plan

- [ ] t02 — Create `vertebra-databricks` crate manifests (`tasks/t02-crate-manifests.md`)
- [ ] t03 — Register workspace member and crate root (`tasks/t03-workspace-member-and-root.md`)
- [ ] t04 — Implement `DatabricksError` and exception mapping (`tasks/t04-errors-and-mapping.md`)
- [ ] t05 — Implement `TokenSource` callback bridge with Rust cache (`tasks/t05-token-source.md`)
- [ ] t06 — Implement shared codec types, path router, and parameters (`tasks/t06-codec-types-and-params.md`)
- [ ] t07 — Implement REST v2.0 models and inline decoding (`tasks/t07-rest-models-and-inline-decode.md`)
- [ ] t08 — Implement LZ4 decompression and streaming Arrow SHM writer (`tasks/t08-arrow-ipc-lz4-and-shm.md`)
- [ ] t09 — Implement inline-to-SHM and Arrow-to-rows conversion (`tasks/t09-arrow-rows-and-inline-shm.md`)
- [ ] t10 — Implement REST submit, poll, and cancel (`tasks/t10-rest-submit-poll-cancel.md`)
- [ ] t11 — Implement REST results and pooled presigned downloads (`tasks/t11-rest-results-and-presigned-download.md`)
- [ ] t12 — Implement Thrift `TBinaryProtocol` (`tasks/t12-thrift-binary-protocol.md`)
- [ ] t13 — Implement `TCLIService` types and request encoders (`tasks/t13-thrift-request-encoders.md`)
- [ ] t14 — Implement `TCLIService` response decoders (`tasks/t14-thrift-response-decoders.md`)
- [ ] t15 — Implement Thrift HTTP session and operation flow (`tasks/t15-thrift-session-and-operations.md`)
- [ ] t16 — Implement Thrift result fetching (`tasks/t16-thrift-result-fetch.md`)
- [ ] t17 — Implement unified `DatabricksClient` facade and hoist `LeaseSlot` (`tasks/t17-unified-client-facade.md`)
- [ ] t18 — Implement `SyncDatabricksCursor` and hoist sync queue helper (`tasks/t18-sync-cursor.md`)
- [ ] t19 — Implement `AsyncDatabricksCursor` (`tasks/t19-async-cursor.md`)
- [ ] t20 — Implement `SyncDatabricksClient` (`tasks/t20-sync-client.md`)
- [ ] t21 — Implement `AsyncDatabricksClient` and type stub (`tasks/t21-async-client-and-stub.md`)
- [ ] t22 — Add compiled extension tests (`tasks/t22-extension-tests.md`)
- [ ] t23 — Implement CLI token commands (`tasks/t23-cli-token-commands.md`)
- [ ] t24 — Implement `DatabricksTokenProvider` (`tasks/t24-token-provider.md`)
- [ ] t25 — Add dialect tag and `DatabricksConfig` (`tasks/t25-dialect-tag-and-config.md`)
- [ ] t26 — Implement `DatabricksCore` (`tasks/t26-core-native-bridge.md`)
- [ ] t27 — Implement `_DatabricksDriverBase` and `SyncDatabricksDriver` (`tasks/t27-sync-driver.md`)
- [ ] t28 — Implement `AsyncDatabricksDriver` and parametrize driver tests (`tasks/t28-async-driver.md`)
- [ ] t29 — Export adapter package and register config (`tasks/t29-adapter-exports-and-registry.md`)
- [ ] t30 — Re-export dialect tag and wire root `pyproject.toml` (`tasks/t30-driver-init-and-root-pyproject.md`)
- [ ] t31 — Wire wheel scripts and `Makefile` targets (`tasks/t31-wheel-scripts-and-makefile.md`)
- [ ] t32 — Wire CI and release workflows (`tasks/t32-ci-and-release-workflows.md`)
- [ ] t33 — Exclude `_databricks.pyi` from sibling wheels (`tasks/t33-sibling-stub-excludes.md`)
- [ ] t34 — Wire wheel, free-threading, conformance, and live tests (`tasks/t34-wheel-gil-conformance-live-tests.md`)
- [ ] t35 — Update review areas, stub docs, and `AGENTS.md` (`tasks/t35-review-areas-and-docs.md`)

### Parallel Starts and Ordering

- **Parallel start:** `t02` and `t23` touch separate files and start together.
- **Rust chain:** `t02` -> `t03` -> ... -> `t21` -> `t22`, strictly sequential because module tasks update `src/lib.rs` and `t17`/`t18` hoist helpers into `vertebra-db`.
- **Python track:** `t23` -> `t24` -> `t25`; `t26` waits for `t21` and `t25`; then `t27` -> `t28` sequentially because `_base.py` lands in `t27` and `t28` parametrizes the shared `test_driver.py`.
- **After `t21`:** `t33` runs in parallel with `t22` and `t26`..`t30`.
- **Wiring tail:** `t29` -> `t30` -> `t31` (also after `t33` so `test_optional_driver_wheels.py` never races) -> `t32` -> `t34` (also after `t22`) -> `t35`.

### Fast Chapter Gate (< 60s)

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --quiet
! cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-databricks -e normal -i ring 2>/dev/null | grep -q '^ring v'
uv run --no-sync python -m mypy.stubtest vertebra._databricks
uv run --no-sync pytest src/py/tests/unit/db/adapters/databricks/ -q --tb=short
```

`make lint-all`, `make databricks-wheel-check`, and live tests run at `/flow:finish`.

## 6. Current State & Remaining Plan Snapshot

- **Status / State:** `stable` / `planned` (`plan_revision: 4`, `plan_commit: a75234db`).
- **Completed Tasks:** `0` of `34`.
- **Next Ready Tasks:** `t02`, `t23`.

[^research-dossier]: `.agents/bundles/specs/native-driver-databricks/research/native-drivers-for-remaining-engines_20261205.md` — Feasibility study for pure-Rust driver wheels.
: `.agents/bundles/specs/native-driver-databricks/spec.md` — Root multi-chapter specification for four native driver wheels.
[^cleanup-spec]: `.agents/bundles/product/product-guidelines.md` — Pre-release debt cleanup specification and post-cleanup contracts.
[^cleanup-wheels]: `tools/scripts/verify_wheels.py` — Consolidated `verify_wheels.py` and `WHEEL_PACKAGES` contract.
[^cleanup-packaging]: `src/py/tests/unit/build/packaging/test_extension_wheels.py` — Split packaging test layout under `test_extension_wheels.py`.
[^cargo-workspace]: `src/rs/Cargo.toml` — Workspace members and pinned `reqwest`, `arrow-ipc`, `futures-util`, and `lz4_flex` dependencies.
[^db-lib]: `src/rs/vertebra-db/src/lib.rs` — Process-default `aws-lc-rs` crypto provider installer and shared modules.
[^db-py-cursor]: `src/rs/vertebra-db/src/py_cursor.rs` — `BufferedCursorState` and `build_description_7tuple`.
[^bigquery-crate]: `src/rs/vertebra-bigquery/Cargo.toml` — Reference HTTP and Arrow IPC companion crate manifest.
[^bigquery-pyproject]: `src/rs/vertebra-bigquery/pyproject.toml` — Reference `maturin` wheel manifest and sibling stub exclusions.
[^bigquery-cursor]: `src/rs/vertebra-bigquery/src/cursor.rs` — Reference `CursorState` wrapper.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig` — Dialect tags and base database configuration.
[^registry]: `src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES` — Configuration class tuple for URL dispatch.
[^wheel-builder]: `tools/scripts/build_ci_wheels.py` — CI wheel packaging and isolation verifier.
[^tcliservice-idl]: https://github.com/databricks/databricks-sql-python/blob/main/src/databricks/sql/thrift_api/TCLIService/ttypes.py — Generated `TCLIService` types with Databricks extension field ids.
[^statement-api]: https://docs.databricks.com/api/workspace/statementexecution — Statement Execution API reference (`wait_timeout`, dispositions, `25 MiB` inline limit).
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Optional driver wheel boundaries and `ShmCapsule` ownership.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native PEP 249 cursor and broker lease rules.
[^release-workflow]: `.github/workflows/release.yaml` — Per-package `upload_pypi` matrix using OIDC Trusted Publishers.
[^pypi-warehouse-github-oidc]: https://github.com/pypi/warehouse/blob/main/warehouse/oidc/models/github.py — `PendingGitHubPublisher` unique constraint `_pending_github_oidc_publisher_uc`.
