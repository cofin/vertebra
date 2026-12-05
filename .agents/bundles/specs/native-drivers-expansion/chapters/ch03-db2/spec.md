---
type: Chapter
flow_id: native-drivers-expansion
chapter_id: ch03-db2
title: "Native IBM Db2 LUW Driver Wheel"
description: "Add the optional pure-Rust vertebra-db2 companion PyO3 extension, fail-loud type stub, and Python adapter backed by justybase-db2."
status: draft
state: planned
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters:
  - ch02-mongodb
replan_trigger: null
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
current_task: ch03-db2:t01
last_verified_checkpoint: null
last_reviewed_commit: 1e737c47
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T19:45:00Z"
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
    resource: .agents/bundles/research/native-drivers-for-remaining-engines_20261205.md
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
  - id: crate-justybase-db2
    resource: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
    title: "Pure-Rust DRDA client crate for IBM Db2 LUW"
---

# Native IBM Db2 LUW Driver Wheel (`ch03-db2`)

<!-- truth: start -->
- Users install `vertebra-core[db2]` to connect to IBM Db2 LUW over pure-Rust DRDA/DDM without any IBM CLI or ODBC library [^root-spec] [^adr-004].
- `src/rs/vertebra-db2/` compiles to `vertebra._db2` with `#[pymodule(gil_used = false)]` for free-threaded Python `3.14t` and `3.15t` [^adr-004].
- The crate pins `justybase-db2 = "=0.1.0-alpha.3"` (MIT, MSRV `1.98.1`), following `vertebra-oracle`'s exact-version prerelease precedent [^oracle-crate] [^crate-justybase-db2].
- Transitive `ring` from `justybase-db2` stays isolated inside the `_db2` companion wheel without adding `ring` edges to sibling crates (`vertebra-bigquery`, `vertebra-mongodb`, `vertebra-redis`, `vertebra-oracle`) [^root-spec] [^crate-justybase-db2].
- All result reads stream through `Db2RowReader` into `ArrowCursor` `ShmCapsule` frames to bypass the upstream `32 MiB` materialized result cap [^crate-justybase-db2].
- Caller-supplied GSSAPI/Kerberos tokens pass through directly and fail closed without falling back to password authentication [^root-spec].
- `Db2Config` registers `DB2_DIALECT_TAG = 15` and schemes `db2` and `db2s`, while sharing one Rust statement runner across cursors and single-call methods [^driver-common] [^adr-006].
- `verify_db2_wheel.py` rejects `libdb2`, `libdb2o`, `libdb2clixml4c`, and `libibm_db` dynamic links and confirms sibling `.pyi` stub isolation [^oracle-verifier] [^wheel-verify].
<!-- truth: end -->

## 1. Specification, Context & Provenance

Python users can connect to IBM Db2 LUW `11.5` and `12.1` through an optional pure-Rust wheel. Installing `vertebra-core[db2]` removes external IBM CLI driver downloads and native C library linkage [^research-dossier] [^adr-004]. The extension supports CPython `3.12` through `3.15`, including free-threaded `3.14t` and `3.15t` builds.

This chapter depends on `ch02-mongodb` because every companion wheel updates the same shared workspace, packaging, test, and documentation files [^root-spec]. When `ch03-db2` completes, total repository PyO3 extensions rise from `15` (`core` plus `14` companions after `ch02-mongodb`) to `16`.

### 1.1 Chapter Scope & Deliverables

- Rust companion crate `src/rs/vertebra-db2/` exposing `vertebra._db2` (`gil_used = false`, distinct drainer attribute `_vertebra_db2_completion_drainer`).
- Fail-loud PEP 561 stub `src/py/vertebra/_db2.pyi` verified by `mypy.stubtest`.
- Pure-Rust wheel and sdist verifier `tools/scripts/verify_db2_wheel.py` modeled on `verify_oracle_wheel.py` [^oracle-verifier].
- Python adapter package `src/py/vertebra/db/adapters/db2/` (`config.py`, `core.py`, `_sync.py`, `_async.py`, `driver.py`, `__init__.py`).
- Offline DRDA/DDM loopback replay tests in `src/rs/vertebra-db2/tests/drda_replay.rs`, unit tests under `src/py/tests/unit/db/`, and live tests in `src/py/tests/integration/db/test_db2_native.py`.
- Sequential shared wiring across the 14 parent-spec files plus `conformance_gate.py`, `src/py/tests/integration/conftest.py`, `test_packaging_and_pgo.py`, and alphabetical `_db2.pyi` exclusions in sibling `src/rs/vertebra-*/pyproject.toml` manifests.

### 1.2 Code Analysis & Seam Summary

All line bounds come from repository inspection at commit `1e737c47`, the feasibility study [^research-dossier], and direct source inspection of `justybase-db2` `0.1.0-alpha.3` [^crate-justybase-db2]. No live Db2 server was queried during planning.

| Area | Reference File / Seam | Role in `ch03-db2` |
| --- | --- | --- |
| Crate pin precedent | `src/rs/vertebra-oracle/Cargo.toml:1-48` | Exact prerelease crate pin (`=version`) and `vertebra-db` features [^oracle-crate]. |
| Crate module layout | `src/rs/vertebra-mssql/src/lib.rs:1-67` | Sync completion queue helper and module organization [^mssql-crate]. |
| Wheel isolation check | `tools/scripts/verify_oracle_wheel.py:1-40` | Forbidden C library scan, sdist check, and isolated venv check [^oracle-verifier]. |
| Dialect tags | `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig` | Assign `DB2_DIALECT_TAG = 15` and lazy driver resolution [^driver-common]. |
| URL scheme dispatch | `src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES` | Register `Db2Config` for `db2://` and `db2s://` [^registry]. |
| Strict stub exclusions | `src/py/tests/unit/build/test_packaging_and_pgo.py:655-715` | Asserts sorted `exclude` list across every companion `pyproject.toml` [^packaging-test]. |
| Live container matrix | `src/py/tests/integration/conformance_gate.py::ServiceVersionMatrix` | Maps `db2` version `12.1` to `db2_service` (`icr.io/db2_community/db2:12.1.5.0`) [^conformance-matrix]. |
| Integration fixture | `src/py/tests/integration/conftest.py:430-460` | Wires `vtb_db2_config` container config factory [^conftest-int]. |

### 1.3 Open Decisions

| Topic | Options |
| --- | --- |
| Db2 CI container image policy | `(Recommended)` Enable `icr.io/db2_community/db2:12.1.5.0` on `amd64` runners after verifying CI image license terms. Alternative: keep Db2 live conformance manual-only. |

## 2. Requirements, Concrete Contracts & Architecture

This chapter satisfies shared requirements **REQ-01** through **REQ-06** and Db2-specific requirements **REQ-30** through **REQ-34** from the parent spec [^root-spec].

- **REQ-01 (Companion Wheel Isolation):** `src/rs/vertebra-db2/pyproject.toml` pins `vertebra-core==0.10.0`, includes only `vertebra/_db2.pyi`, and excludes `.py`, `.so`, `py.typed`, and all sibling `.pyi` stubs. Every sibling `src/rs/vertebra-*/pyproject.toml` adds `**/py/vertebra/_db2.pyi` in alphabetical order [^optional-wheels-test] [^packaging-test].
- **REQ-02 (Free-Threaded Safety):** `#[pymodule(gil_used = false)] pub fn _db2` releases the GIL via `py.detach` for sync calls and uses `DB2_COMPLETION_DRAINER_ATTR = "_vertebra_db2_completion_drainer"` for async calls [^adr-004].
- **REQ-03 (Canonical Exceptions & Arrow Capsules):** Resolve exception types from `vertebra._vertebra` via `vertebra_db::py_errors` and hand off `ArrowCursor` via producer-owned `vertebra.ShmCapsule` callbacks [^adr-004].
- **REQ-04 (Registry & Dialect Tag):** Add `DB2_DIALECT_TAG = 15` in `_common.py`, expose `Db2Config.from_url()` and `pool_key()`, and register `Db2Config` in `REGISTERED_CONFIG_TYPES` for schemes `db2` and `db2s` [^driver-common] [^registry].
- **REQ-05 (Fail-Loud Stubs & Metadata Parity):** Pass `mypy.stubtest vertebra._db2`, `check_extras.py`, `check_package_metadata.py`, and `make db2-wheel-check` [^wheel-builder].
- **REQ-06 (Isolated `ring` Policy):** Accept `ring` transitively from `justybase-db2 = "=0.1.0-alpha.3"` inside `vertebra-db2` only, without introducing new `ring` edges into sibling crates (pre-existing `rcgen` `0.14.11` edges in `vertebra-db/dialer` remain unchanged) [^crate-justybase-db2].
- **REQ-30 (DRDA Transport & TLS):** Connect over pure-Rust DRDA/DDM on TCP and TLS `1.2` or `1.3` with optional custom CA PEM staged to a `0600` temp file (`Config.ssl_root_ca_path`). Map IBM-style `security` options (`SSL` enables TLS; `TCP`/`TCPIP` uses plaintext; `KERBEROS`/`GSSAPI` requires a caller token). Reject `tls_profile="strict"`, `trust_server_certificate=True`, and custom SNI overrides with `ImproperConfigurationError` because `justybase-db2` `0.1.0-alpha.3` constructs `ClientConfig` internally.
- **REQ-31 (Authentication & Fail-Closed Tokens):** Support SECMEC `3` (`USRIDPWD`), `7` (`USRENCPWD`), and `9` (`EUSRIDPWD`) auto-negotiation, plus SECMEC `11` (`KERBEROS`/`GSSAPI`). Stage caller-supplied GSSAPI token bytes to a `0600` zeroized temp file (`Config.gssapi_token_file`) and abort on failure without falling back to password login.
- **REQ-32 (Pooling, Leases & SQL Surface):** Expose `SyncDb2Client`, `AsyncDb2Client`, `SyncDb2Pool`, `AsyncDb2Pool`, `SyncDb2Cursor`, and `AsyncDb2Cursor` in `vertebra._db2`, plus matching Python adapter classes. Share one Rust `Db2StatementRunner` across cursors and single-call methods (`fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml`), with connection pooling, prepared SQL (`?` qmark binds), transactions, savepoints, and checkout broker leases (`DIALECT_TAG_DB2 = 15`) [^adr-006].
- **REQ-33 (Streaming Arrow, LOBs & Cancel):** Stream all query results through `Db2RowReader` into chunked Arrow `RecordBatch` frames written via `ShmArrowStreamWriter` (`/vtb-db2-<pid>-<seq>`). Preserve explicit Arrow schema on zero-row results. Expose progressive LOB chunk streaming (`SyncDb2LobReader`, `AsyncDb2LobReader`) and DRDA SQL interrupt cancellation.
- **REQ-34 (Offline Replay & Container Conformance):** Provide offline DRDA/DDM replay tests in `tests/drda_replay.rs` and wire `pytest_databases.docker.db2` (`icr.io/db2_community/db2:12.1.5.0`, `amd64` only) into `test_driver_conformance.py` and `test_db2_native.py` [^conftest-root] [^conformance].

### 2.1 Public Surface Contract

- **Extension module:** `vertebra._db2` exports `__version__`, `FREE_THREADED`, `GIL_USED`, `broker_engine_capsule`, `SyncDb2Client`, `AsyncDb2Client`, `SyncDb2Pool`, `AsyncDb2Pool`, `SyncDb2Cursor`, `AsyncDb2Cursor`, `SyncDb2LobReader`, and `AsyncDb2LobReader`.
- **Single-call methods on clients and pools:** `fetch_rows(sql, params=None) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]`, `fetch_dicts(sql, params=None) -> list[dict[str, Any]]`, `fetch_value(sql, params=None) -> Any`, `execute_dml(sql, params=None) -> tuple[int, Any]`.
- **Python adapter package:** `vertebra.db.adapters.db2` lazily exports `DB2_DIALECT_TAG`, `ArrowCursor`, `Db2Config`, `Db2Core`, `SyncDb2Driver`, `AsyncDb2Driver`, `SyncDb2Pool`, and `AsyncDb2Pool`.
- **URL schemes & defaults:** `db2://user:password@host:50000/database` (plaintext unless `security=SSL` or `tls=true`) and `db2s://user:password@host:50000/database` (TLS enabled by default). Reject `:memory:` and `memory://` with `ImproperConfigurationError`.
- **Verified upstream crate API (`justybase-db2 = "=0.1.0-alpha.3"`):** Root re-exports verified from crate source are `Config`, `ProtocolLimits`, `parse_dsn`, `redact_dsn`, `Db2Error`, `Db2ErrorKind`, `Db2OperationOutcome`, `Db2BatchError`, `Db2Warning`, `Db2Session`, `Db2RowReader`, `Db2RowRef`, `Db2LobReader`, `Db2LobValue`, `Db2InterruptHandle`, `Db2IsolationLevel`, `Db2Statement`, `Db2Transaction`, `Db2Value`, `Db2ValueRef`, `Db2Pool`, `Db2PoolOptions`, and `Db2PooledSession`. Use `Db2Session::query_stream*` / `query_prepared_stream*` (`set_auto_commit(false)` for streaming inside transactions, because `Db2Transaction` exposes only materialized `query*`). Drive `SyncDb2LobReader` and `AsyncDb2LobReader` over a bounded `tokio::sync::mpsc` chunk task because `Db2LobReader<'reader, 'session>` borrows both `Db2RowReader` and `Db2Session`.

### 2.2 Non-Goals / Out-of-Scope

- IBM Db2 for z/OS and IBM i wire compatibility.
- Full SQLSpec, ADK, Litestar, SQLAlchemy dialect, and events store integrations (tracked in a follow-up spec).
- Wrapping, downloading, or dynamically linking `ibm_db`, `libdb2`, or ODBC driver managers.
- Db2 `LOAD` or `IMPORT` bulk utilities and client-generated Kerberos ticket acquisition via system `krb5`.
- Delayed-commit pipeline extensions (`pipeline.py`) beyond standard SQL execution and `execute_many`.

### 2.3 Failure Modes / Invariants

- **Upstream `32 MiB` materialization cap:** Never call a full-result materialization helper on `justybase-db2`. Route every query through `Db2RowReader` chunked streaming so result sets above `32 MiB` complete cleanly.
- **Kerberos fallback hazard:** When `krb_token` or `security=KERBEROS`/`GSSAPI` is configured, never attach or fall back to password credentials. If token auth fails or token bytes are empty, raise an error immediately.
- **TLS downgrade & strict profile policy:** `db2s://` and `security=SSL` must refuse plaintext downgrade. `tls_profile="strict"`, `trust_server_certificate=True`, and custom SNI overrides raise `ImproperConfigurationError` (matching `MySQLCore` and `OracleCore`), because `justybase-db2` `0.1.0-alpha.3` constructs `ClientConfig::builder()` internally with `ServerName::try_from(config.host.clone())`. Reject invalid `security` values or non-PEM custom CA bundles during config validation.
- **Zero-row Arrow schema loss:** Empty `SELECT` results must emit a valid Arrow IPC stream containing every column `Field` derived from DRDA column metadata.
- **SHM capsule and broker lease leaks:** Dropping an `ArrowCursor`, cancelling an async task, or raising mid-stream must invoke the `ShmCapsule` producer cleanup callback and release the `LeaseGuard` [^adr-004] [^adr-006].
- **Sibling stub leakage:** Every sibling companion `pyproject.toml` must list `**/py/vertebra/_db2.pyi` in sorted order so `maturin build` never bundles `_db2.pyi` into another wheel [^packaging-test].
- **Architecture restriction on live containers:** `icr.io/db2_community/db2:12.1.5.0` runs on `linux/amd64` only. Integration fixture setup must skip on non-`amd64` hosts unless `VERTEBRA_CONFORMANCE_DB2_DSN` points to an external server.
- **Secret redaction:** `Db2Config.__repr__`, native `Debug`/`__repr__`, and error strings must never emit passwords or raw GSSAPI token bytes.

## 3. Documentation & OKF Knowledge Plan

- `[0/4 files documented]` Update `.agents/skills/review-core/references/areas.toml`, `docs/reference/native-stubs/index.md`, `docs/reference/native-stubs/data.md`, and `AGENTS.md` in `t31`.
- Create `src/rs/vertebra-db2/README.md` in `t13` so `check_package_metadata.py` passes with valid PyPI-facing package text.
- Refresh `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` and ADR-004 wheel counts during parent-spec closeout (not inside this chapter).

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Owning Task(s) | Verification Strategy | Canonical Test / Doc Check |
| --- | --- | --- | --- |
| REQ-01 | `ch03-db2:t01`, `ch03-db2:t15`, `ch03-db2:t22`–`t27`, `ch03-db2:t30` | `static_validation`, `behavior_tdd` | `make db2-wheel-check`, `test_optional_driver_wheels.py`, `test_packaging_and_pgo.py` |
| REQ-02 | `ch03-db2:t11`, `ch03-db2:t12`, `ch03-db2:t13`, `ch03-db2:t18`, `ch03-db2:t19` | `behavior_tdd` | `GIL_USED is False` and threaded pytest assertions in `test_db2_sync_driver.py` |
| REQ-03 | `ch03-db2:t02`, `ch03-db2:t05`, `ch03-db2:t11`, `ch03-db2:t12` | `behavior_tdd` | Exception class identity and `ShmCapsule` drop tests |
| REQ-04 | `ch03-db2:t16`, `ch03-db2:t17`, `ch03-db2:t21` | `behavior_tdd` | `test_db2_config.py` URL dispatch and `pool_key()` checks |
| REQ-05 | `ch03-db2:t13`, `ch03-db2:t14`, `ch03-db2:t22`, `ch03-db2:t28`, `ch03-db2:t31` | `static_validation`, `documentation_validation` | `mypy.stubtest vertebra._db2`, `check_extras.py`, `check_package_metadata.py` |
| REQ-06 | `ch03-db2:t01`, `ch03-db2:t22` | `static_validation` | `cargo tree -p vertebra-db2 -i ring` isolated to `_db2` |
| REQ-30 | `ch03-db2:t03`, `ch03-db2:t06`, `ch03-db2:t13`, `ch03-db2:t17` | `behavior_tdd`, `integration_acceptance` | `config.rs`, `transport.rs`, `tests/drda_replay.rs`, `test_db2_config.py` |
| REQ-31 | `ch03-db2:t03`, `ch03-db2:t06`, `ch03-db2:t13`, `ch03-db2:t17` | `behavior_tdd`, `integration_acceptance` | Fail-closed GSSAPI replay test without password fallback |
| REQ-32 | `ch03-db2:t07`, `ch03-db2:t08`, `ch03-db2:t09`, `ch03-db2:t10`, `ch03-db2:t11`, `ch03-db2:t12`, `ch03-db2:t18`, `ch03-db2:t19`, `ch03-db2:t20` | `behavior_tdd` | Shared runner, PEP 249 cursor, transaction, pool, and broker lease tests |
| REQ-33 | `ch03-db2:t04`, `ch03-db2:t05`, `ch03-db2:t09`, `ch03-db2:t11`, `ch03-db2:t12`, `ch03-db2:t13`, `ch03-db2:t20` | `behavior_tdd`, `integration_acceptance` | Streaming `> 32 MiB` logical rows, progressive LOB read, and DRDA cancel tests |
| REQ-34 | `ch03-db2:t13`, `ch03-db2:t20`, `ch03-db2:t28`, `ch03-db2:t29`, `ch03-db2:t30` | `integration_acceptance` | `cargo test -p vertebra-db2`, `make db-conformance ENGINE=db2` (`amd64`) |

## 5. Implementation Plan

Tasks in the same dependency step edit separate files and can run concurrently. `t01` registers `"vertebra-db2"` in `src/rs/Cargo.toml` and refreshes `src/rs/Cargo.lock` with a minimal compiling `src/lib.rs`, and `t13` runs full `cargo test -p vertebra-db2`. `t16` registers `DB2_DIALECT_TAG = 15` in `_common.py` and `driver/__init__.py` so every Python adapter task (`t16`–`t20`) runs live `pytest`.

### Rust Companion Crate (`src/rs/vertebra-db2/`)

- [ ] t01 — Scaffold `vertebra-db2` crate manifest and maturin config (tasks/t01-scaffold-crate-manifest.md)
- [ ] t02 — Implement Db2 error classification and SQLSTATE mapping (tasks/t02-errors-and-sqlstate.md)
- [ ] t03 — Implement Db2 config, URL parser, and IBM security mapping (tasks/t03-rust-config-and-security.md)
- [ ] t04 — Implement Db2 type codecs, binds, and LOB reader trait (tasks/t04-type-codecs-and-lob-trait.md)
- [ ] t05 — Implement streaming Arrow IPC `ShmRegion` export (tasks/t05-streaming-arrow-shm-export.md)
- [ ] t06 — Implement DRDA transport, TLS, SECMEC, and fail-closed GSSAPI (tasks/t06-drda-transport-and-secmec.md)
- [ ] t07 — Implement connection pool, transactions, and statement cache (tasks/t07-connection-pool-and-transactions.md)
- [ ] t08 — Implement shared-memory checkout broker backend (tasks/t08-shm-checkout-broker.md)
- [ ] t09 — Implement shared statement runner over `Db2RowReader` (tasks/t09-shared-statement-runner.md)
- [ ] t10 — Implement native `SyncDb2Cursor` and `AsyncDb2Cursor` (tasks/t10-native-pep249-cursors.md)
- [ ] t11 — Implement PyO3 `SyncDb2Client`, `SyncDb2Pool`, and `SyncDb2LobReader` (tasks/t11-pyo3-sync-client-and-pool.md)
- [ ] t12 — Implement PyO3 `AsyncDb2Client`, `AsyncDb2Pool`, and `AsyncDb2LobReader` (tasks/t12-pyo3-async-client-and-pool.md)
- [ ] t13 — Wire `#[pymodule(gil_used = false)] _db2` and offline DRDA replay tests (tasks/t13-pymodule-and-drda-replay-tests.md)

### Type Stub, Wheel Verifier & Python Adapter

- [ ] t14 — Author fail-loud `vertebra._db2.pyi` type stub (tasks/t14-type-stub-pyi.md)
- [ ] t15 — Add pure-Rust Db2 wheel and sdist isolation verifier (tasks/t15-wheel-isolation-verifier.md)
- [ ] t16 — Add Python `Db2Core` client factory and unit tests (tasks/t16-python-db2-core.md)
- [ ] t17 — Add Python `Db2Config` and config validation unit tests (tasks/t17-python-db2-config.md)
- [ ] t18 — Add `SyncDb2Driver`, `SyncDb2Pool`, and sync unit tests (tasks/t18-python-sync-driver-and-pool.md)
- [ ] t19 — Add `AsyncDb2Driver`, `AsyncDb2Pool`, and async unit tests (tasks/t19-python-async-driver-and-pool.md)
- [ ] t20 — Add adapter barrel, lazy package exports, and native live tests (tasks/t20-adapter-exports-and-live-tests.md)

### Shared Wiring, Sibling Stub Exclusions & Docs

- [ ] t21 — Register `DB2_DIALECT_TAG = 15` and `Db2Config` in driver registry (tasks/t21-register-dialect-and-config.md)
- [ ] t22 — Wire workspace Cargo, root pyproject extras, and CI wheel builder (tasks/t22-wire-cargo-pyproject-wheels.md)
- [ ] t23 — Exclude `_db2.pyi` from sibling wheels batch 1 (tasks/t23-exclude-stub-siblings-batch-1.md)
- [ ] t24 — Exclude `_db2.pyi` from sibling wheels batch 2 (tasks/t24-exclude-stub-siblings-batch-2.md)
- [ ] t25 — Exclude `_db2.pyi` from sibling wheels batch 3 (tasks/t25-exclude-stub-siblings-batch-3.md)
- [ ] t26 — Exclude `_db2.pyi` from sibling wheels batch 4 (tasks/t26-exclude-stub-siblings-batch-4.md)
- [ ] t27 — Exclude `_db2.pyi` from sibling wheels batch 5 (tasks/t27-exclude-stub-siblings-batch-5.md)
- [ ] t28 — Wire Makefile targets, CI matrix, and release workflow (tasks/t28-wire-makefile-ci-release.md)
- [ ] t29 — Register Db2 Docker fixture plugin and conformance engine matrix (tasks/t29-register-docker-fixture-matrix.md)
- [ ] t30 — Add Db2 conformance spec and optional wheel isolation tests (tasks/t30-conformance-and-wheel-tests.md)
- [ ] t31 — Update review areas, native-stubs docs, and `AGENTS.md` (tasks/t31-update-areas-docs-agents.md)

### Chapter Verification Checkpoint

Run these commands once after completing `t31` to verify the full chapter before independent review:

```bash
# Build the debug _db2 extension and run Rust unit and replay tests
make dev-ext EXT=db2
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet

# Verify ring stays confined to vertebra-db2 and is absent from aws-lc-rs-only companions
cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-db2 -e normal -i ring
cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-bigquery -e normal -i ring
cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-mongodb -e normal -i ring

# Run Db2 Python unit tests, stubtest, metadata, and wheel isolation checks
make db2-test && make db2-wheel-check
make lint-all

# Run live container conformance on linux/amd64 hosts with Docker
make db-conformance ENGINE=db2 VERSION=12.1
```

## 6. Current State & Remaining Plan Snapshot

- **Status / State:** `draft` / `planned` (`planning_status: complete`, `plan_revision: 2`, `plan_commit: 1e737c47`, `state_revision: 1`).
- **Depends On:** `ch02-mongodb` (must close and pass review before executing `ch03-db2`).
- **Completed Tasks:** `0` of `31`.
- **Current Task:** `ch03-db2:t01`.
- **Last Reviewed Commit:** `1e737c47`.

[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Parent specification defining REQ-01 through REQ-06 and REQ-30 through REQ-34.
[^research-dossier]: `.agents/bundles/research/native-drivers-for-remaining-engines_20261205.md` — Feasibility study covering pure-Rust companion wheels and `justybase-db2`.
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
[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
