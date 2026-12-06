---
type: Chapter
flow_id: native-drivers-expansion
chapter_id: ch01-databricks
title: "Native Databricks SQL Driver Wheel"
description: "Deliver the optional pure-Rust vertebra-databricks PyO3 companion wheel with REST v2.0, HiveServer2 Thrift over HTTP, Arrow SHM cursors, and Python adapters."
status: stable
state: planned
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters: []
replan_trigger: null
plan_revision: 3
plan_commit: ca4b96e4
state_revision: 1
current_task: ch01-databricks:t01
last_verified_checkpoint: null
last_reviewed_commit: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T23:30:00Z"
sources:
  - id: research-dossier
    resource: .agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md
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
  - id: storage-verify
    resource: tools/scripts/verify_storage_wheel.py
    title: "Companion wheel, sdist, and isolated venv verifier"
  - id: packaging-test
    resource: src/py/tests/unit/build/test_packaging_and_pgo.py::test_optional_extension_pyproject_isolation_and_bundler_extra
    title: "Exact-equality sibling stub exclusion assertion"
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
- Users install `vertebra-core[databricks]` to get the pure-Rust `vertebra._databricks` extension with `gil_used = false` and no C or ODBC dependencies [^root-spec] [^adr-004].
- The wheel pins `vertebra-core==<current>`, where `<current>` is `[tool.bumpversion].current_version` in root `pyproject.toml` (`0.11.0` at `ca4b96e4`) [^bigquery-pyproject].
- `vertebra-databricks` reuses workspace `reqwest` `0.13` (`rustls` + `aws_lc_rs`), `arrow-ipc = "=60.1.0"`, `arrow-schema = "=60.2.0"`, and `lz4_flex` `0.14`, with no normal `ring` edges [^cargo-workspace] [^db-lib].
- SQL warehouse paths (`/sql/1.0/endpoints/<id>`, `/sql/1.0/warehouses/<id>`) use Statement Execution REST API v2.0 with `EXTERNAL_LINKS` + `ARROW_STREAM`, plus `INLINE` + `JSON_ARRAY` [^statement-api].
- The REST client sends the undocumented `result_compression = "LZ4_FRAME"` field and retries once without it on an HTTP `400` naming the field [^statement-api].
- Cluster paths (`/sql/protocolv1/o/<org_id>/<cluster_id>`) use clean-room HiveServer2 Thrift (`TBinaryProtocol`) over HTTP, including bound `TSparkParameter` values [^tcliservice-idl].
- Presigned result downloads use a separate HTTP client that never sends `Authorization`, including across redirects [^root-spec].
- `DatabricksConfig` claims `DATABRICKS_DIALECT_TAG = 13` and URL scheme `databricks` [^driver-common] [^registry].
- Cursors and single-call methods share one Rust statement runner and release broker leases through `LeaseGuard` [^adr-006].
- `t01` fixes the stale line-36 doc comment in `src/rs/vertebra-db/src/connection.rs` from `ring` to `aws-lc-rs` [^db-connection].
<!-- truth: end -->

## 1. Specification, Context & Provenance

Python callers query Databricks SQL warehouses and interactive clusters through `vertebra-core[databricks]` without ODBC or vendor connector packages [^research-dossier] [^root-spec]. The wheel targets Python `3.12` through `3.15`, including free-threaded `3.14t` and `3.15t`.

### 1.1 Chapter Scope

- Fix the stale TLS provider doc comment in `src/rs/vertebra-db/src/connection.rs` line 36 (`REQ-16`) [^db-connection].
- Add the Rust crate `src/rs/vertebra-databricks/` compiling to `vertebra._databricks` (`gil_used = false`) [^bigquery-crate].
- Implement Statement Execution REST API v2.0 (`REQ-10`, `REQ-11`) and HiveServer2 Thrift over HTTP (`REQ-12`).
- Ship the fail-loud PEP 561 stub `src/py/vertebra/_databricks.pyi`.
- Add `src/py/vertebra/db/adapters/databricks/` with Python token resolution (`REQ-13`, `REQ-14`).
- Add `hyper` loopback REST and Thrift tests plus opt-in live warehouse tests (`REQ-15`).
- Wire the wheel into packaging, wheel checks, CI, release, registry, conformance, review routing, and docs (`REQ-01`..`REQ-06`).

No Docker image exists for Databricks, so `src/py/tests/conftest.py` stays unchanged.

### 1.2 Code Analysis & Seam Summary

| Area | Files Examined | Public Seam |
| --- | --- | --- |
| Workspace deps | `src/rs/Cargo.toml:1-116` | Workspace `reqwest`, `arrow-*`, `lz4_flex`, `rustls` (`aws_lc_rs`) |
| TLS doc bug | `src/rs/vertebra-db/src/connection.rs:36-37` | Stale `ring` doc comment on `install_rustls_provider` re-export |
| Shared DB crate | `src/rs/vertebra-db/src/lib.rs:19-110` | `install_rustls_provider`, `ShmArrowStreamWriter`, `LeaseGuard`, `py_errors`, `py_cursor`, `py_async` |
| Error resolver | `src/rs/vertebra-db/src/py_errors.rs:11-32`, `218-280` | `DbPyExceptionTypes`, `resolve_db_exceptions`, `instantiate_db_exc` |
| Cursor state | `src/rs/vertebra-db/src/py_cursor.rs:78-241` | `BufferedCursorState`, `build_description_7tuple` [^db-py-cursor] |
| SHM writer | `src/rs/vertebra-db/src/arrow_shm.rs:268-440`, `py_broker.rs:9-25` | `ShmArrowStreamWriter`, `next_shm_name`, `FREE_THREADED` |
| Reference crate | `src/rs/vertebra-bigquery/Cargo.toml:1-46`, `pyproject.toml:1-60` | Companion manifest and sibling stub exclusions |
| Reference cursor | `src/rs/vertebra-bigquery/src/cursor.rs:54-175` | `CursorState` wrapper and `store_query_result` [^bigquery-cursor] |
| Dialect tags | `src/py/vertebra/db/driver/_common.py:25-60` | Next free tag is `13` |
| URL registry | `src/py/vertebra/db/registry.py:17-132` | `AnyDatabaseConfig`, `REGISTERED_CONFIG_TYPES` |
| Wheel checks | `tools/scripts/verify_storage_wheel.py:22-144`, `build_ci_wheels.py:50-80` | `COMPANION_SPECS`, `COMPANION_PACKAGES` [^storage-verify] [^wheel-builder] |
| Packaging test | `src/py/tests/unit/build/test_packaging_and_pgo.py:655-712` | Exact-equality `other_stubs` list [^packaging-test] |

Repository inspection reflects commit `ca4b96e4`. Outbound `reqwest` HTTPS clients keep library TLS defaults instead of `tls_profile`, matching `database-driver-limitations.md`.

## 2. Requirements, Concrete Contracts & Architecture

This chapter satisfies shared requirements `REQ-01`..`REQ-06` for Databricks and engine requirements `REQ-10`..`REQ-16` [^root-spec].

### 2.1 Rust Crate Layout (`src/rs/vertebra-databricks/`)

Each module task adds its own `pub mod` line to `src/lib.rs`, so the crate compiles after every task.

| Module | Contents | Task |
| --- | --- | --- |
| `Cargo.toml`, `pyproject.toml`, `build.rs` | `[lib] name = "_databricks"`, `cdylib` + `rlib`; `vertebra-db` features `arrow-shm`, `pyo3`, `rustls-provider` | `t02` |
| `src/lib.rs` | Crate root, `DATABRICKS_COMPLETION_DRAINER_ATTR`, `#[pymodule(gil_used = false)]` | `t03`, `t20`, `t21` |
| `src/errors.rs` | `DatabricksError`, secret redaction, canonical exception mapping | `t04` |
| `src/token.rs` | `TokenSource` (static or Python callback via `spawn_blocking`) | `t05` |
| `src/codec.rs` | Shared value types, `HttpPathTarget`, parameter JSON, positional `?` rewriter | `t06` |
| `src/rest_models.rs` | REST v2.0 serde structs, `format_wait_timeout`, inline `JSON_ARRAY` decoding | `t07` |
| `src/arrow_ipc.rs` | `LZ4_FRAME` decompression, schema mapping, multi-stream SHM writer | `t08` |
| `src/arrow_rows.rs` | Inline rows to SHM, Arrow streams to rows | `t09` |
| `src/rest_client.rs` | Submit, poll, cancel, `401` retry, `result_compression` fallback | `t10` |
| `src/download.rs`, `src/rest_results.rs` | Presigned downloader, chunk pagination, `execute_raw` | `t11` |
| `src/thrift_proto.rs` | `TBinaryProtocol` reader and writer with bounds | `t12` |
| `src/thrift_types.rs` | `TCLIService` handles, status, request encoders | `t13` |
| `src/thrift_decode.rs` | Response decoders, `directResults`, `tcolumns_to_rows` | `t14` |
| `src/thrift_client.rs` | HTTP transport, session reuse, execute and poll | `t15` |
| `src/thrift_fetch.rs` | Result fetch loop, Arrow batches, Cloud Fetch links | `t16` |
| `src/client.rs` | `DatabricksClient` facade and the single statement runner | `t17` |
| `src/cursor.rs`, `src/async_cursor.rs` | `SyncDatabricksCursor`, `AsyncDatabricksCursor` | `t18`, `t19` |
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

`CursorState` wraps `BufferedCursorState` from `src/rs/vertebra-db/src/py_cursor.rs:78-241` [^db-py-cursor]. `describe_columns` calls `build_description_7tuple` as-is, so precision and scale are `None` in every 7-tuple. `t18` owns the exact `store_query_result` contract.

### 2.5 Python Adapter Layout (`src/py/vertebra/db/adapters/databricks/`)

| Module | Contents | Task |
| --- | --- | --- |
| `_cli.py` | `run_cli_token_command` and CLI output parsers (`databricks`, `az`, `gcloud`) | `t23` |
| `auth.py` | `DatabricksTokenProvider` (callback, PAT, OAuth M2M, env, config file, CLI) | `t24` |
| `config.py` | `DatabricksConfig` (`dialect_tag = 13`, `from_url`, `pool_key`) | `t25` |
| `core.py` | `DatabricksCore` native client factory and parameter JSON encoder | `t26` |
| `_sync.py`, `_async.py` | `SyncDatabricksDriver`, `AsyncDatabricksDriver` | `t27`, `t28` |
| `driver.py`, `__init__.py` | Re-exports and `lazy_exports` package root | `t29` |

### 2.6 Non-Goals / Out-of-Scope

- SQLSpec, ADK, Litestar, SQLAlchemy dialect, and events store extensions for Databricks.
- Unity Catalog volume file APIs beyond SQL result links.
- Interactive OAuth U2M browser login flows.
- MongoDB, Db2, and Sybase (`ch02`..`ch04`).

### 2.7 Failure Modes / Invariants

- **Credential leakage on presigned links:** the download client never attaches `Authorization`, drops `authorization` from link headers, and follows at most `5` redirects manually.
- **Token leakage in errors or pool keys:** error text redacts `Bearer` values and URL signature parameters; `pool_key()` stores only SHA-256 digests.
- **Mixed TLS providers:** `cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-databricks -e normal -i ring` prints no `ring v` line.
- **Hung CLI auth:** CLI commands run with `shell=False` and kill the process group on timeout.
- **Malformed Thrift frames:** the reader enforces depth `<= 64` and lengths `<= 256 MiB` before allocating.
- **Zero-row schema loss:** empty REST or Thrift results still write an Arrow `Schema` frame plus EOS.
- **Early drop or cancellation:** dropping `ArrowCursor` runs the `ShmCapsule` cleanup, async task cancellation issues a server-side cancel, and dropping a client releases `LeaseGuard`.
- **Red tree between tasks:** `t33` adds the sibling stub excludes and updates both the exact-equality `other_stubs` assertion and the `test_optional_driver_wheels.py` sibling-manifest list in one task [^packaging-test].

## 3. Documentation & OKF Knowledge Plan

- `t03` adds `src/rs/vertebra-databricks/README.md`.
- `t35` updates `.agents/skills/review-core/references/areas.toml`, `docs/reference/native-stubs/index.md`, and `AGENTS.md`.
- `t36` adds the `vertebra._databricks` section to `docs/reference/native-stubs/data.md`.
- Spec closeout after `ch04-sybase` refreshes `database-drivers-and-dialers.md` and `adr-004`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Owning Tasks | Verification |
| --- | --- | --- |
| REQ-01 | `t02`, `t03`, `t30`, `t31`, `t32`, `t33`, `t34` | Manifest version assert, packaging tests, `make databricks-wheel-check` at finish |
| REQ-02 | `t18`..`t22`, `t34` | `GIL_USED is False`, free-threading test ids |
| REQ-03 | `t04`, `t08`, `t09`, `t21`, `t22`, `t27`, `t28` | Exception identity, redaction, SHM cleanup tests |
| REQ-04 | `t25`, `t29`, `t30` | Dialect tag, `from_url`, registry tests |
| REQ-05 | `t03`, `t21`, `t30`, `t31`, `t32`, `t35`, `t36` | `mypy.stubtest`, `check_extras.py`, `check_package_metadata.py` |
| REQ-06 | `t02`, `t03`, `t17` | `cargo tree ... -e normal -i ring` has no `ring v` line |
| REQ-10 | `t06`, `t07`, `t10`, `t17` | REST submit, poll, timeout, cancel loopback tests |
| REQ-11 | `t07`, `t08`, `t09`, `t11` | `EXTERNAL_LINKS`, `LZ4_FRAME`, `INLINE`, stripped `Authorization` |
| REQ-12 | `t06`, `t12`..`t17` | Thrift encoder, decoder, client, and fetch loopback tests |
| REQ-13 | `t05`, `t23`, `t24`, `t26` | PAT, OAuth, env, config file, CLI timeout tests |
| REQ-14 | `t17`..`t22`, `t25`..`t29` | Shared runner, cursor, driver, and lease tests |
| REQ-15 | `t10`, `t11`, `t15`, `t16`, `t17`, `t34` | `cargo test` loopback suites and opt-in live tests |
| REQ-16 | `t01` | Doc comment check and `cargo test -p vertebra-db` |

## 5. Implementation Plan

- [ ] t01 — Fix stale TLS doc comment in `vertebra-db` (`tasks/t01-fix-tls-doc-comment.md`)
- [ ] t02 — Create `vertebra-databricks` crate manifests (`tasks/t02-crate-manifests.md`)
- [ ] t03 — Register workspace member and crate root (`tasks/t03-workspace-member-and-root.md`)
- [ ] t04 — Implement `DatabricksError` and exception mapping (`tasks/t04-errors-and-mapping.md`)
- [ ] t05 — Implement `TokenSource` callback bridge (`tasks/t05-token-source.md`)
- [ ] t06 — Implement shared codec types, path router, and parameters (`tasks/t06-codec-types-and-params.md`)
- [ ] t07 — Implement REST v2.0 models and inline decoding (`tasks/t07-rest-models-and-inline-decode.md`)
- [ ] t08 — Implement LZ4 decompression and Arrow SHM stream writer (`tasks/t08-arrow-ipc-lz4-and-shm.md`)
- [ ] t09 — Implement inline-to-SHM and Arrow-to-rows conversion (`tasks/t09-arrow-rows-and-inline-shm.md`)
- [ ] t10 — Implement REST submit, poll, and cancel (`tasks/t10-rest-submit-poll-cancel.md`)
- [ ] t11 — Implement REST results and presigned downloads (`tasks/t11-rest-results-and-presigned-download.md`)
- [ ] t12 — Implement Thrift `TBinaryProtocol` (`tasks/t12-thrift-binary-protocol.md`)
- [ ] t13 — Implement `TCLIService` types and request encoders (`tasks/t13-thrift-request-encoders.md`)
- [ ] t14 — Implement `TCLIService` response decoders (`tasks/t14-thrift-response-decoders.md`)
- [ ] t15 — Implement Thrift HTTP session and operation flow (`tasks/t15-thrift-session-and-operations.md`)
- [ ] t16 — Implement Thrift result fetching (`tasks/t16-thrift-result-fetch.md`)
- [ ] t17 — Implement unified `DatabricksClient` facade (`tasks/t17-unified-client-facade.md`)
- [ ] t18 — Implement cursor helpers and `SyncDatabricksCursor` (`tasks/t18-sync-cursor.md`)
- [ ] t19 — Implement `AsyncDatabricksCursor` (`tasks/t19-async-cursor.md`)
- [ ] t20 — Implement `SyncDatabricksClient` (`tasks/t20-sync-client.md`)
- [ ] t21 — Implement `AsyncDatabricksClient` and type stub (`tasks/t21-async-client-and-stub.md`)
- [ ] t22 — Add compiled extension tests (`tasks/t22-extension-tests.md`)
- [ ] t23 — Implement CLI token commands (`tasks/t23-cli-token-commands.md`)
- [ ] t24 — Implement `DatabricksTokenProvider` (`tasks/t24-token-provider.md`)
- [ ] t25 — Add dialect tag and `DatabricksConfig` (`tasks/t25-dialect-tag-and-config.md`)
- [ ] t26 — Implement `DatabricksCore` (`tasks/t26-core-native-bridge.md`)
- [ ] t27 — Implement `SyncDatabricksDriver` (`tasks/t27-sync-driver.md`)
- [ ] t28 — Implement `AsyncDatabricksDriver` (`tasks/t28-async-driver.md`)
- [ ] t29 — Export adapter package and register config (`tasks/t29-adapter-exports-and-registry.md`)
- [ ] t30 — Re-export dialect tag and wire root `pyproject.toml` (`tasks/t30-driver-init-and-root-pyproject.md`)
- [ ] t31 — Wire wheel scripts and `Makefile` targets (`tasks/t31-wheel-scripts-and-makefile.md`)
- [ ] t32 — Wire CI and release workflows (`tasks/t32-ci-and-release-workflows.md`)
- [ ] t33 — Exclude `_databricks.pyi` from sibling wheels (`tasks/t33-sibling-stub-excludes.md`)
- [ ] t34 — Wire wheel, free-threading, conformance, and live tests (`tasks/t34-wheel-gil-conformance-live-tests.md`)
- [ ] t35 — Update review areas, stub index, and `AGENTS.md` (`tasks/t35-review-areas-and-docs.md`)
- [ ] t36 — Document `vertebra._databricks` in the data stub reference (`tasks/t36-native-stubs-data-doc.md`)

### Parallel Starts and Ordering

- **Parallel start:** `t01`, `t02`, and `t23` touch separate files.
- **Rust chain:** `t03` -> `t04` -> ... -> `t22`, one task at a time because each adds a `pub mod` line to `src/lib.rs`.
- **Python track:** `t23` -> `t24` -> `t25`; `t26` waits for `t21` and `t25`; then `t27` and `t28` run in parallel.
- **After `t21`:** `t33` runs alongside the Python track.
- **Wiring tail:** `t29` -> `t30` -> `t31` -> `t32` -> `t34` (also after `t22` and `t33`) -> `t35` and `t36` in parallel.

### Fast Chapter Gate (< 60s)

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --quiet
! cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-databricks -e normal -i ring 2>/dev/null | grep -q '^ring v'
uv run --no-sync python -m mypy.stubtest vertebra._databricks
uv run --no-sync pytest src/py/tests/unit/db/test_databricks*.py -q --tb=short
```

`make lint-all`, `make databricks-wheel-check`, and live tests run at `/flow:finish`.

## 6. Current State & Remaining Plan Snapshot

- **Status / State:** `stable` / `planned` (`plan_revision: 3`, `plan_commit: ca4b96e4`).
- **Completed Tasks:** `0` of `36`.
- **Next Ready Tasks:** `ch01-databricks:t01`, `ch01-databricks:t02`, `ch01-databricks:t23`.

[^research-dossier]: `.agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md` — Feasibility study for pure-Rust driver wheels.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Root multi-chapter specification for four native driver wheels.
[^cargo-workspace]: `src/rs/Cargo.toml` — Workspace members and pinned `reqwest`, `arrow-ipc`, and `lz4_flex` dependencies.
[^db-connection]: `src/rs/vertebra-db/src/connection.rs` — Shared transport module with stale TLS comment on line 36.
[^db-lib]: `src/rs/vertebra-db/src/lib.rs` — Process-default `aws-lc-rs` crypto provider installer and shared modules.
[^db-py-cursor]: `src/rs/vertebra-db/src/py_cursor.rs` — `BufferedCursorState` and `build_description_7tuple`.
[^bigquery-crate]: `src/rs/vertebra-bigquery/Cargo.toml` — Reference HTTP and Arrow IPC companion crate manifest.
[^bigquery-pyproject]: `src/rs/vertebra-bigquery/pyproject.toml` — Reference `maturin` wheel manifest and sibling stub exclusions.
[^bigquery-cursor]: `src/rs/vertebra-bigquery/src/cursor.rs` — Reference `CursorState` wrapper.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig` — Dialect tags and base database configuration.
[^registry]: `src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES` — Configuration class tuple for URL dispatch.
[^wheel-builder]: `tools/scripts/build_ci_wheels.py` — CI wheel packaging and isolation verifier.
[^storage-verify]: `tools/scripts/verify_storage_wheel.py` — Companion wheel, sdist, and isolated venv verifier.
[^packaging-test]: `src/py/tests/unit/build/test_packaging_and_pgo.py::test_optional_extension_pyproject_isolation_and_bundler_extra` — Exact sibling stub exclusion list.
[^tcliservice-idl]: https://github.com/databricks/databricks-sql-python/blob/main/src/databricks/sql/thrift_api/TCLIService/ttypes.py — Generated `TCLIService` types with Databricks extension field ids.
[^statement-api]: https://docs.databricks.com/api/workspace/statementexecution — Statement Execution API reference (`wait_timeout`, dispositions, `25 MiB` inline limit).
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Optional driver wheel boundaries and `ShmCapsule` ownership.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native PEP 249 cursor and broker lease rules.
