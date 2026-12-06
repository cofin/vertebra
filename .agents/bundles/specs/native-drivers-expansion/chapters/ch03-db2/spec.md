---
type: Chapter
flow_id: native-drivers-expansion
chapter_id: ch03-db2
title: "Native IBM Db2 LUW Driver Wheel"
description: "Add the optional pure-Rust vertebra-db2 companion PyO3 extension, fail-loud type stub, and Python adapter backed by justybase-db2."
status: stable
state: planned
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters:
  - ch02-mongodb
replan_trigger: null
plan_revision: 3
plan_commit: ca4b96e4
state_revision: 1
current_task: ch03-db2:t01
last_verified_checkpoint: null
last_reviewed_commit: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T23:30:00Z"
tags:
  - feature
  - database
  - drivers
  - pyo3
  - db2
  - drda
sources:
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Parent multi-chapter specification for four pure-Rust driver wheels"
  - id: research-dossier
    resource: .agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md
    title: "Feasibility study for pure-Rust driver wheels"
  - id: mssql-crate
    resource: src/rs/vertebra-mssql/Cargo.toml
    title: "Reference wire-protocol companion crate layout"
  - id: oracle-crate
    resource: src/rs/vertebra-oracle/Cargo.toml
    title: "Exact-version pin precedent for a prerelease upstream crate"
  - id: oracle-verifier
    resource: tools/scripts/verify_oracle_wheel.py
    title: "Companion wheel, sdist, and pure-Rust linkage verifier pattern"
  - id: wheel-verify
    resource: tools/scripts/_wheel_verify.py
    title: "Shared wheel isolation and native linkage helpers"
  - id: wheel-builder
    resource: tools/scripts/build_ci_wheels.py
    title: "CI wheel build and isolation matrix"
  - id: driver-common
    resource: src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig
    title: "Dialect tags and base database configuration contract"
  - id: registry
    resource: src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES
    title: "Registered configuration tuple for URL scheme dispatch"
  - id: conformance
    resource: src/py/tests/integration/db/test_driver_conformance.py::EngineConformanceSpec
    title: "Cross-engine SQL conformance specification table"
  - id: conformance-matrix
    resource: src/py/tests/integration/conformance_gate.py::ServiceVersionMatrix
    title: "Conformance engine allowlist and versioned fixture registry"
  - id: conftest-root
    resource: src/py/tests/conftest.py
    title: "Pytest database container fixture plugin list"
  - id: conftest-int
    resource: src/py/tests/integration/conftest.py
    title: "Integration container config fixtures"
  - id: optional-wheels-test
    resource: src/py/tests/unit/db/test_optional_driver_wheels.py
    title: "Companion wheel stub exclusion and MissingDependencyError unit tests"
  - id: packaging-test
    resource: src/py/tests/unit/build/test_packaging_and_pgo.py
    title: "Strict sibling stub exclusion order assertions"
  - id: adr-004
    resource: .agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "Optional driver wheels and shared-memory capsule ownership"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native PEP 249 cursors and connection-scoped leases"
  - id: db-lib
    resource: src/rs/vertebra-db/src/lib.rs
    title: "install_rustls_provider installs aws-lc-rs as the process default"
  - id: crate-justybase-db2
    resource: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
    title: "Pure-Rust DRDA client crate for IBM Db2 LUW"
---

# Native IBM Db2 LUW Driver Wheel (`ch03-db2`)

<!-- truth: start -->
- Users install `vertebra-core[db2]` to reach IBM Db2 LUW over pure-Rust DRDA/DDM without IBM CLI or ODBC libraries [^root-spec] [^adr-004].
- `src/rs/vertebra-db2/` builds `vertebra._db2` with `#[pymodule(gil_used = false)]` for free-threaded `3.14t` and `3.15t` [^adr-004].
- The crate pins `justybase-db2 = "=0.1.0-alpha.3"` (MIT, MSRV `1.98.1`, verified on `rustc 1.100.0`), following the `vertebra-oracle` exact-pin precedent [^oracle-crate] [^crate-justybase-db2].
- The wheel pins `vertebra-core==<current>`, where `<current>` is root `[tool.bumpversion].current_version` (`0.11.0` at `ca4b96e4`) [^root-spec].
- aws-lc-rs is the active rustls provider: `vertebra-db2` calls `vertebra_db::install_rustls_provider()` before every connect and interrupt, because upstream builds `ClientConfig` without a provider while enabling `tokio-rustls/ring` [^db-lib] [^crate-justybase-db2].
- `ring` is linked only for upstream `ring::rand`; pre-existing `ring` edges (`rcgen` in `vertebra-db`, `vertebra-mssql -> tiberius -> rustls-webpki -> ring`) stay unchanged [^root-spec].
- All reads stream through async `Db2RowReader` calls into `ArrowCursor` `ShmCapsule` frames, avoiding the upstream `32 MiB` materialized result cap [^crate-justybase-db2].
- GSSAPI tokens fail closed without password fallback; a static token limits the pool to one connection, and a token provider runs on every connect [^root-spec].
- Staged CA and token files live as long as the owning client or pool, because upstream re-reads them on reconnect and interrupt [^crate-justybase-db2].
- `Db2Config` registers `DB2_DIALECT_TAG = 15` and schemes `db2` and `db2s`; one Rust statement runner serves cursors and single-call methods [^driver-common] [^adr-006].
- `verify_db2_wheel.py` rejects `libdb2`, `libdb2o`, `libdb2clixml4c`, and `libibm_db` links and checks sibling stub isolation [^oracle-verifier] [^wheel-verify].
<!-- truth: end -->

## 1. Specification, Context & Provenance

Python users can connect to IBM Db2 LUW `11.5` and `12.1` through an optional pure-Rust wheel. Installing `vertebra-core[db2]` removes IBM CLI driver downloads and native C library linkage [^research-dossier] [^adr-004]. The extension supports CPython `3.12` through `3.15`, including `3.14t` and `3.15t`.

This chapter depends on `ch02-mongodb` because every companion wheel edits the same shared files [^root-spec]. Databricks (tag `13`) and MongoDB (tag `14`) land first, so shared-file read sets name symbols instead of line ranges. When `ch03-db2` completes, the repository ships `16` PyO3 extensions (`core` plus `15` companions).

### 1.1 Chapter Scope & Deliverables

- Rust crate `src/rs/vertebra-db2/` exposing `vertebra._db2` with drainer attribute `_vertebra_db2_completion_drainer`.
- Fail-loud stub `src/py/vertebra/_db2.pyi` checked by `mypy.stubtest`.
- Wheel and sdist verifier `tools/scripts/verify_db2_wheel.py` [^oracle-verifier].
- Python adapter package `src/py/vertebra/db/adapters/db2/`.
- Offline replay tests in `src/rs/vertebra-db2/tests/drda_replay.rs`, unit tests under `src/py/tests/unit/db/`, and live tests in `src/py/tests/integration/db/test_db2_native.py`.
- Shared wiring across the parent-spec file list and `_db2.pyi` exclusions in every sibling `src/rs/vertebra-*/pyproject.toml`.

### 1.2 Code Analysis & Seam Summary

Bounds come from repository inspection at `ca4b96e4` and from the `justybase-db2 0.1.0-alpha.3` source [^crate-justybase-db2]. No live Db2 server was queried.

| Area | Reference File / Seam | Role in `ch03-db2` |
| --- | --- | --- |
| Crate pin precedent | `src/rs/vertebra-oracle/Cargo.toml:1-48` | Exact prerelease pin and `vertebra-db` features [^oracle-crate]. |
| Provider install | `src/rs/vertebra-db/src/lib.rs:48-53`, `src/rs/vertebra-mssql/src/transport.rs:99` | `install_rustls_provider()` before connect [^db-lib] [^mssql-crate]. |
| Wheel isolation | `tools/scripts/verify_oracle_wheel.py:1-40` | Forbidden library, sdist, and venv checks [^oracle-verifier]. |
| Dialect tags | `_common.py::BaseDatabaseConfig` | `DB2_DIALECT_TAG = 15` [^driver-common]. |
| URL dispatch | `registry.py::REGISTERED_CONFIG_TYPES` | `db2://` and `db2s://` [^registry]. |
| Stub exclusions | `test_packaging_and_pgo.py::test_optional_extension_pyproject_isolation_and_bundler_extra` | One shared `other_stubs` list for all companions [^packaging-test]. |
| Live matrix | `conformance_gate.py::ServiceVersionMatrix` | `db2` `12.1` -> `db2_service` [^conformance-matrix]. |
| Integration fixture | `integration/conftest.py::vtb_oracle_config` | Pattern for `vtb_db2_config` [^conftest-int]. |

Upstream facts the plan relies on:

| Fact | Upstream Location | Consequence |
| --- | --- | --- |
| `connect_tls` calls `ClientConfig::builder()` with no provider; crate enables `tokio-rustls/ring` | `session.rs:6761`, `Cargo.toml` | Install aws-lc-rs before connect and interrupt (`t08`). |
| `ring::rand` drives EUSRIDPWD key generation | `security/mod.rs:17` | `ring` stays linked; it is not the TLS provider. |
| `interrupt_handle()` errors without an RDB interrupt token | `session.rs:2084-2090` | Cancel handle is optional; cancel returns `NotSupported` (`t08`). |
| `Db2InterruptHandle::interrupt` is async and opens a new TCP or TLS connection | `session.rs:1705-1725` | Spawn on the DB runtime with a `query_timeout_ms` bound; keep CA files alive (`t07`, `t08`). |
| TLS rewrites port `50000` to `50001` | `session.rs:1936-1938` | TLS default port `50001`; explicit `50000` with TLS is rejected (`t03`, `t23`). |
| `Db2RowReader::next`/`next_ref` and `Db2LobReader::next_chunk` are async | `session.rs:712`, `:830`, `:1065` | Async `Db2RowStream` and `Db2LobChunkSource` (`t06`, `t13`). |
| An unfinished `Db2RowReader` drop closes the session | `session.rs:1447-1459` | Runner closes readers explicitly (`t12`). |
| `Db2Value` has `Integer(i64)`, no 16/32-bit or `Float32`; temporals arrive as `Text`; `Db2LobValue` reference is private | `session.rs:389-487` | Local mapping functions in `t04`. |
| Replay helpers serve handshake plus `INTEGER` blocks and are `#[doc(hidden)]` | `replay.rs:303`, `:337` | Offline tests cover streaming only (`t20`). |

### 1.3 Open Decisions

| Topic | Options |
| --- | --- |
| Db2 CI container image policy | `(Recommended)` Enable `icr.io/db2_community/db2:12.1.5.0` on `amd64` runners after checking the image license. Alternative: keep Db2 live conformance manual-only. |

## 2. Requirements, Concrete Contracts & Architecture

This chapter satisfies **REQ-01** through **REQ-06** and **REQ-30** through **REQ-34** from the parent spec [^root-spec].

- **REQ-01 (Companion Wheel Isolation):** `src/rs/vertebra-db2/pyproject.toml` pins `vertebra-core==<current>`, includes only `vertebra/_db2.pyi`, and excludes `.py`, `.so`, `py.typed`, and sibling stubs. Every sibling manifest excludes `**/py/vertebra/_db2.pyi` in sorted order [^optional-wheels-test] [^packaging-test].
- **REQ-02 (Free-Threaded Safety):** `#[pymodule(gil_used = false)] pub fn _db2` releases the GIL with `py.detach` for sync calls and uses `_vertebra_db2_completion_drainer` for async calls [^adr-004].
- **REQ-03 (Canonical Exceptions & Arrow Capsules):** Exceptions resolve from `vertebra._vertebra` through `vertebra_db::py_errors`; `ArrowCursor` hands off through producer-owned `vertebra.ShmCapsule` callbacks [^adr-004].
- **REQ-04 (Registry & Dialect Tag):** `DB2_DIALECT_TAG = 15` in `_common.py`, `Db2Config.from_url()` and `pool_key()`, and registration for `db2` and `db2s` [^driver-common] [^registry].
- **REQ-05 (Fail-Loud Stubs & Metadata Parity):** `mypy.stubtest vertebra._db2`, `check_extras.py`, `check_package_metadata.py`, and `make db2-wheel-check` pass [^wheel-builder].
- **REQ-06 (TLS Provider & `ring` Policy):** aws-lc-rs is the process rustls provider, installed before every connect and interrupt. `ring` enters only through `justybase-db2` and adds no edges to sibling crates [^db-lib] [^crate-justybase-db2].
- **REQ-30 (DRDA Transport & TLS):** DRDA over TCP or TLS `1.2`/`1.3`, optional custom CA staged to a `0600` file for `Config.ssl_root_ca_path`, and IBM `security` mapping. `tls_profile="strict"`, `trust_server_certificate=True`, and SNI overrides raise `ImproperConfigurationError` because upstream builds `ClientConfig` itself.
- **REQ-31 (Authentication & Fail-Closed Tokens):** SECMEC `3`, `7`, and `9` with auto-negotiation, plus SECMEC `11` with caller-supplied GSSAPI tokens staged to `0600` files. A static token caps the pool at one connection; a sync `token_provider` runs on each connect. Token failure never falls back to password login.
- **REQ-32 (Pooling, Leases & SQL Surface):** `SyncDb2Client`, `AsyncDb2Client`, `SyncDb2Pool`, `AsyncDb2Pool`, `SyncDb2Cursor`, and `AsyncDb2Cursor` share one `Db2StatementRunner` with pooling, `?` binds, transactions, savepoints, and broker leases (`DIALECT_TAG_DB2 = 15`) [^adr-006].
- **REQ-33 (Streaming Arrow, LOBs & Cancel):** Async `Db2RowReader` reads feed chunked Arrow frames (`/vtb-db2-<pid>-<seq>`) with explicit zero-row schemas. LOBs stream through a channel-backed producer task. Cancel spawns the DRDA interrupt on the DB runtime and returns `NotSupported` when the server sent no interrupt token.
- **REQ-34 (Offline Replay & Container Conformance):** Upstream replay helpers back offline streaming and pre-I/O auth tests. `pytest_databases.docker.db2` (`amd64` only) backs live and conformance tests, which own TLS CA, LOB, and interrupt coverage [^conftest-root] [^conformance].

### 2.1 Public Surface Contract

- **Extension module:** `vertebra._db2` exports `__version__`, `FREE_THREADED`, `GIL_USED`, `broker_engine_capsule`, `SyncDb2Client`, `AsyncDb2Client`, `SyncDb2Pool`, `AsyncDb2Pool`, `SyncDb2Cursor`, `AsyncDb2Cursor`, `SyncDb2LobReader`, and `AsyncDb2LobReader`.
- **Single-call methods:** `fetch_rows(sql, params=None) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]`, `fetch_dicts`, `fetch_value`, `execute_dml(sql, params=None) -> tuple[int, Any]`.
- **Python package:** `vertebra.db.adapters.db2` lazily exports `DB2_DIALECT_TAG`, `ArrowCursor`, `Db2Config`, `Db2Core`, `SyncDb2Driver`, `AsyncDb2Driver`, `SyncDb2Pool`, and `AsyncDb2Pool`.
- **URLs:** `db2://user:password@host:50000/database` (plaintext unless `security=SSL` or `tls=true`) and `db2s://user:password@host:50001/database`. `:memory:` and `memory://` raise `ImproperConfigurationError`.
- **Local Rust names:** `Db2Connection` and `Db2PoolSettings` avoid clashes with the upstream `Db2Session` and `Db2PoolOptions` re-exports. Local `Db2Error` and `Db2ErrorKind` refer to upstream types by full path.
- **Upstream calls:** `Db2Session::connect`, `query_stream*`, `execute_with_params`, `execute_insert_with_params`, `execute_batch_with_params`, `set_auto_commit`, `set_current_isolation`, `set_current_schema`, `commit`, `rollback`, `interrupt_handle`, `Db2RowReader::{columns, next, next_ref, open_lob, close}`, `Db2LobReader::{next_chunk, close}`, and `Db2InterruptHandle::interrupt`. Materialized `query*` and `Db2Transaction` APIs are never called.

### 2.2 Non-Goals / Out-of-Scope

- IBM Db2 for z/OS and IBM i.
- SQLSpec, ADK, Litestar, SQLAlchemy dialect, and events store integrations.
- Wrapping or linking `ibm_db`, `libdb2`, or ODBC driver managers.
- Db2 `LOAD`/`IMPORT` utilities and client-side Kerberos ticket acquisition.
- Async `token_provider` callables; the provider is a sync callable.
- Offline TLS, LOB, and interrupt replay; the upstream replay helpers do not serve them.

### 2.3 Failure Modes / Invariants

- **Provider panic:** With both rustls providers compiled, `ClientConfig::builder()` panics unless a default exists. Every connect and interrupt installs aws-lc-rs first.
- **`32 MiB` cap:** Every query goes through `Db2RowReader`; unfinished readers close explicitly so the session stays usable.
- **Kerberos fallback:** `Db2AuthMethod::Gssapi` holds no password. Empty or rejected tokens raise immediately.
- **Secret file lifetime:** CA and static token files stay on disk while any client, pool, connection, or cancel handle holds the staged-secrets `Arc`, then are zeroed and unlinked.
- **Missing interrupt token:** Connects succeed; `cancel()` raises `NotSupportedError`.
- **TLS downgrade:** `db2s://` and `security=SSL` refuse plaintext. Strict profile, trust-all, SNI overrides, and TLS on explicit port `50000` raise `ImproperConfigurationError`.
- **Zero-row schema:** Empty results emit an IPC stream with every column.
- **SHM and lease leaks:** Drop, cancellation, or mid-stream errors run the `ShmCapsule` cleanup and release the `LeaseGuard` [^adr-004] [^adr-006].
- **Sibling stub leakage:** Sibling excludes and the shared packaging test list change in one task.
- **Live container architecture:** The Db2 image is `linux/amd64` only; fixtures skip elsewhere unless `VERTEBRA_CONFORMANCE_DB2_DSN` is set.
- **Redaction:** `__repr__`, `Debug`, and errors never show passwords or token bytes.

## 3. Documentation & OKF Knowledge Plan

- `[0/4 files documented]` `t34` updates `areas.toml`, `docs/reference/native-stubs/index.md`, `docs/reference/native-stubs/data.md`, and `AGENTS.md`.
- `t19` creates `src/rs/vertebra-db2/README.md` for `check_package_metadata.py`.
- Parent-spec closeout refreshes `database-drivers-and-dialers.md` and ADR-004 wheel counts, and records the dual-provider install rule as a gotcha chapter.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Owning Task(s) | Verification Strategy | Canonical Test / Doc Check |
| --- | --- | --- | --- |
| REQ-01 | `t01`, `t22`, `t29`, `t30` | `static_validation` | `test_packaging_and_pgo.py`, `test_optional_driver_wheels.py`, `make db2-wheel-check` |
| REQ-02 | `t14`, `t16`, `t17`, `t19`, `t25` | `behavior_tdd` | `GIL_USED is False` threaded test in `test_db2_sync_driver.py` |
| REQ-03 | `t02`, `t06`, `t16`, `t17` | `behavior_tdd` | Exception identity and `ShmCapsule` drop tests |
| REQ-04 | `t23`, `t24`, `t28` | `behavior_tdd` | `test_db2_config.py` dispatch and `pool_key()` |
| REQ-05 | `t19`, `t21`, `t29`, `t31`, `t34` | `static_validation` | `mypy.stubtest vertebra._db2`, `check_extras.py`, `check_package_metadata.py` |
| REQ-06 | `t01`, `t08` | `behavior_tdd` | `transport::tests` provider tests (`cargo tree -i ring` is informational; `ring` is linked on purpose) |
| REQ-30 | `t03`, `t07`, `t08`, `t23`, `t27` | `behavior_tdd`, `integration_acceptance` | `config::tests`, `transport::tests`, live TLS CA cases |
| REQ-31 | `t03`, `t07`, `t08`, `t15`, `t20`, `t23` | `behavior_tdd` | Static-token pool cap, provider tests, GSSAPI pre-I/O replay test |
| REQ-32 | `t09`–`t12`, `t14`, `t16`–`t18`, `t25`–`t27` | `behavior_tdd` | Runner, cursor, transaction, pool, and lease tests |
| REQ-33 | `t04`, `t06`, `t08`, `t13`, `t20`, `t27` | `behavior_tdd`, `integration_acceptance` | `> 32 MiB` replay stream, live LOB and interrupt cases |
| REQ-34 | `t20`, `t27`, `t32`, `t33` | `integration_acceptance` | `drda_replay`, `make db-conformance ENGINE=db2` (`amd64`) |

## 5. Implementation Plan

`t01` registers the workspace member with a compiling `src/lib.rs`. Each Rust module task adds its own `pub mod` line and runs `cargo test -p vertebra-db2 --lib <module>::`. `t23` owns `DB2_DIALECT_TAG`, so Python tasks run `pytest` as they land. Tasks that import `vertebra._db2` (`t21`, `t25`, `t26`) run after `t19` and `make dev-ext EXT=db2`.

Ready at start: `t01` and `t23`. After `t01`: `t02` and `t22`. Rust chain: `t02` -> `t03` -> ... -> `t19`, one task at a time because each task adds its own `pub mod` line to `src/lib.rs`. After `t13`: `t20` (test file only) runs beside `t14`. `t25` and `t26` run in parallel, as do `t30`, `t31`, and `t32`.

| Task | Title | Est. LOC | Depends On |
| --- | --- | --- | --- |
| `t01` | Scaffold crate manifest and maturin config | 110 | — |
| `t02` | Error classification and SQLSTATE mapping | 240 | `t01` |
| `t03` | Rust config, URL parser, and security mapping | 290 | `t02` |
| `t04` | Type codecs and upstream value mapping | 270 | `t02`, `t03` |
| `t05` | Python parameter extraction and row conversion | 220 | `t04` |
| `t06` | Streaming Arrow IPC `ShmRegion` export | 280 | `t04`, `t05` |
| `t07` | Staged `0600` secret files | 150 | `t03`, `t06` |
| `t08` | DRDA transport, provider install, and cancel handle | 280 | `t07` |
| `t09` | `Db2Connection`, transactions, and savepoints | 220 | `t08` |
| `t10` | Connection pool | 240 | `t09` |
| `t11` | Shared-memory checkout broker | 210 | `t10` |
| `t12` | Shared statement runner | 260 | `t04`, `t09`, `t11` |
| `t13` | Streaming Arrow and progressive LOB execution | 270 | `t06`, `t12` |
| `t14` | Native PEP 249 cursors | 290 | `t05`, `t12`, `t13` |
| `t15` | Shared PyO3 config, token, and lease helpers | 200 | `t03`, `t14` |
| `t16` | PyO3 `SyncDb2Client` and `SyncDb2LobReader` | 300 | `t11`, `t13`, `t14`, `t15` |
| `t17` | PyO3 `AsyncDb2Client` and `AsyncDb2LobReader` | 300 | `t11`, `t13`, `t14`, `t15`, `t16` |
| `t18` | PyO3 sync and async pools | 280 | `t16`, `t17` |
| `t19` | `_db2` pymodule exports and README | 120 | `t18` |
| `t20` | Offline DRDA replay tests | 140 | `t08`, `t13` |
| `t21` | `vertebra._db2.pyi` stub | 220 | `t19` |
| `t22` | Wheel and sdist isolation verifier | 210 | `t01` |
| `t23` | `DB2_DIALECT_TAG` and Python `Db2Config` | 270 | — |
| `t24` | Python `Db2Core` | 180 | `t23` |
| `t25` | Sync driver and pool | 270 | `t19`, `t24` |
| `t26` | Async driver and pool | 270 | `t19`, `t24` |
| `t27` | Adapter exports and live tests | 270 | `t25`, `t26` |
| `t28` | Registry wiring | 60 | `t27` |
| `t29` | Root pyproject and CI wheel builder | 90 | `t21`, `t22`, `t28` |
| `t30` | Sibling stub excludes and packaging tests | 40 | `t29` |
| `t31` | Makefile, CI, and release workflow | 140 | `t29` |
| `t32` | Docker fixture and conformance matrix | 70 | `t28` |
| `t33` | Conformance, GIL, and missing-wheel tests | 110 | `t30`, `t31`, `t32` |
| `t34` | Review areas, docs, and `AGENTS.md` | 35 | `t33` |

### Rust Companion Crate (`src/rs/vertebra-db2/`)

- [ ] t01 — Scaffold `vertebra-db2` crate manifest and maturin config (tasks/t01-scaffold-crate-manifest.md)
- [ ] t02 — Implement Db2 error classification and SQLSTATE mapping (tasks/t02-errors-and-sqlstate.md)
- [ ] t03 — Implement Db2 config, URL parser, and IBM security mapping (tasks/t03-rust-config-and-security.md)
- [ ] t04 — Implement Db2 type codecs and upstream value mapping (tasks/t04-type-codecs-and-upstream-mapping.md)
- [ ] t05 — Implement Python parameter extraction and row conversion (tasks/t05-python-param-and-row-conversion.md)
- [ ] t06 — Implement streaming Arrow IPC `ShmRegion` export (tasks/t06-streaming-arrow-shm-export.md)
- [ ] t07 — Implement staged `0600` secret files for CA and tokens (tasks/t07-staged-secret-files.md)
- [ ] t08 — Implement DRDA transport, provider install, and cancel handle (tasks/t08-drda-transport-and-cancel.md)
- [ ] t09 — Implement `Db2Connection`, transactions, and savepoints (tasks/t09-connection-and-transactions.md)
- [ ] t10 — Implement the Db2 connection pool (tasks/t10-connection-pool.md)
- [ ] t11 — Implement the shared-memory checkout broker backend (tasks/t11-shm-checkout-broker.md)
- [ ] t12 — Implement the shared statement runner (tasks/t12-shared-statement-runner.md)
- [ ] t13 — Implement streaming Arrow and progressive LOB execution (tasks/t13-streaming-arrow-and-lob-runner.md)
- [ ] t14 — Implement native `SyncDb2Cursor` and `AsyncDb2Cursor` (tasks/t14-native-pep249-cursors.md)
- [ ] t15 — Implement shared PyO3 config, token, and lease helpers (tasks/t15-pyo3-shared-helpers.md)
- [ ] t16 — Implement PyO3 `SyncDb2Client` and `SyncDb2LobReader` (tasks/t16-pyo3-sync-client.md)
- [ ] t17 — Implement PyO3 `AsyncDb2Client` and `AsyncDb2LobReader` (tasks/t17-pyo3-async-client.md)
- [ ] t18 — Implement PyO3 `SyncDb2Pool` and `AsyncDb2Pool` (tasks/t18-pyo3-sync-and-async-pools.md)
- [ ] t19 — Wire the `_db2` pymodule exports and package README (tasks/t19-pymodule-exports-and-readme.md)
- [ ] t20 — Add offline DRDA replay tests for streaming and GSSAPI (tasks/t20-drda-replay-tests.md)

### Type Stub, Wheel Verifier & Python Adapter

- [ ] t21 — Author fail-loud `vertebra._db2.pyi` type stub (tasks/t21-type-stub-pyi.md)
- [ ] t22 — Add pure-Rust Db2 wheel and sdist isolation verifier (tasks/t22-wheel-isolation-verifier.md)
- [ ] t23 — Add `DB2_DIALECT_TAG` and Python `Db2Config` (tasks/t23-python-db2-config-and-tag.md)
- [ ] t24 — Add Python `Db2Core` client factory (tasks/t24-python-db2-core.md)
- [ ] t25 — Add `SyncDb2Driver`, `SyncDb2Pool`, and sync unit tests (tasks/t25-python-sync-driver-and-pool.md)
- [ ] t26 — Add `AsyncDb2Driver`, `AsyncDb2Pool`, and async unit tests (tasks/t26-python-async-driver-and-pool.md)
- [ ] t27 — Add adapter barrel, lazy exports, and live Db2 tests (tasks/t27-adapter-exports-and-live-tests.md)

### Shared Wiring, Sibling Stub Exclusions & Docs

- [ ] t28 — Register `Db2Config` and drivers in the registry (tasks/t28-register-driver-registry.md)
- [ ] t29 — Wire root pyproject extras and CI wheel builder (tasks/t29-wire-root-pyproject-and-wheels.md)
- [ ] t30 — Exclude `_db2.pyi` from sibling wheels and update packaging tests (tasks/t30-exclude-stub-from-siblings.md)
- [ ] t31 — Wire `Makefile` targets, CI, and release workflow (tasks/t31-wire-makefile-ci-release.md)
- [ ] t32 — Register Db2 Docker fixture and conformance matrix (tasks/t32-register-docker-fixture-matrix.md)
- [ ] t33 — Add Db2 conformance spec, GIL, and missing-wheel tests (tasks/t33-conformance-and-gil-tests.md)
- [ ] t34 — Update review areas, native-stubs docs, and `AGENTS.md` (tasks/t34-update-areas-docs-agents.md)

### Fast Chapter Gate (`< 60s`)

Run once per `/flow:implement` batch after `make dev-ext EXT=db2`:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib --quiet
uv run --no-sync python -m mypy.stubtest vertebra._db2
uv run --no-sync pytest src/py/tests/unit/db/test_db2_*.py -q
```

`/flow:finish` runs `make lint-all`, `make db2-wheel-check`, `cargo test -p vertebra-db2 --test drda_replay`, and `make db-conformance ENGINE=db2 VERSION=12.1` on `amd64`.

## 6. Current State & Remaining Plan Snapshot

- **Status / State:** `stable` / `planned` (`planning_status: complete`, `plan_revision: 3`, `plan_commit: ca4b96e4`).
- **Depends On:** `ch02-mongodb`.
- **Completed Tasks:** `0` of `34`.
- **Current Task:** `ch03-db2:t01`.
- **Last Reviewed Commit:** none.

[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Parent specification defining REQ-01 through REQ-06 and REQ-30 through REQ-34.
[^research-dossier]: `.agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md` — Feasibility study covering pure-Rust companion wheels and `justybase-db2`.
[^mssql-crate]: `src/rs/vertebra-mssql/Cargo.toml` — Wire-protocol companion crate layout reference.
[^oracle-crate]: `src/rs/vertebra-oracle/Cargo.toml` — Exact-version prerelease dependency pin precedent.
[^oracle-verifier]: `tools/scripts/verify_oracle_wheel.py` — Pure-Rust wheel, sdist, and forbidden-library linkage verifier pattern.
[^wheel-verify]: `tools/scripts/_wheel_verify.py` — Shared archive and native linkage verification helpers.
[^wheel-builder]: `tools/scripts/build_ci_wheels.py` — Build-once CI wheel staging and isolation verifier.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig` — Dialect tag constants and base database config contract.
[^registry]: `src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES` — Configuration tuple driving URL scheme resolution.
[^conformance]: `src/py/tests/integration/db/test_driver_conformance.py::EngineConformanceSpec` — Cross-engine SQL conformance spec table.
[^conformance-matrix]: `src/py/tests/integration/conformance_gate.py::ServiceVersionMatrix` — Allowed engine list and versioned container fixtures.
[^conftest-root]: `src/py/tests/conftest.py` — Pytest database container fixture plugin list.
[^conftest-int]: `src/py/tests/integration/conftest.py` — Integration container config fixtures.
[^optional-wheels-test]: `src/py/tests/unit/db/test_optional_driver_wheels.py` — Optional wheel stub isolation and `MissingDependencyError` unit tests.
[^packaging-test]: `src/py/tests/unit/build/test_packaging_and_pgo.py` — Strict alphabetical sibling stub exclusion assertions.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Companion wheel boundaries and `ShmCapsule` ownership rules.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native PEP 249 cursor and broker lease rules.
[^db-lib]: `src/rs/vertebra-db/src/lib.rs` — `install_rustls_provider()` installs aws-lc-rs as the process default provider.
[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3 — Pure-Rust DRDA client crate for IBM Db2 LUW.
