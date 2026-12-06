---
type: Chapter
flow_id: native-drivers-expansion
chapter_id: ch02-mongodb
title: "Native MongoDB Driver Wheel"
description: "Deliver optional pure-Rust MongoDB companion wheel vertebra-mongodb, fail-loud _mongodb.pyi stub, non-SQL Python adapter, and DocumentConformanceSpec."
status: stable
state: planned
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters:
  - ch01-databricks
replan_trigger: null
plan_revision: 3
plan_commit: ca4b96e4
state_revision: 1
current_task: ch02-mongodb:t01
last_verified_checkpoint: null
last_reviewed_commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T22:00:00Z"
tags:
  - feature
  - database
  - drivers
  - mongodb
  - pyo3
  - bson
sources:
  - id: research-dossier
    resource: .agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md
    title: "Feasibility dossier for pure-Rust companion driver wheels"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Parent specification defining REQ-01 through REQ-06 and REQ-20 through REQ-24"
  - id: root-pyproject
    resource: pyproject.toml
    title: "Root extras, uv sources, and [tool.bumpversion].current_version"
  - id: cargo-workspace
    resource: src/rs/Cargo.toml
    title: "Rust workspace members and pinned Arrow, Tokio, rustls, and PyO3 dependencies"
  - id: db-lib
    resource: src/rs/vertebra-db/src/lib.rs
    title: "Shared database crate features and rustls aws-lc-rs provider installer"
  - id: db-cargo
    resource: src/rs/vertebra-db/Cargo.toml
    title: "Feature table showing dialer depends on rcgen and ring"
  - id: db-py-async
    resource: src/rs/vertebra-db/src/py_async.rs
    title: "Tokio completion bridge and cross-extension ShmCapsule ArrowCursor handoff"
  - id: db-py-errors
    resource: src/rs/vertebra-db/src/py_errors.rs
    title: "Canonical Python database exception resolution and instantiation"
  - id: db-arrow-shm
    resource: src/rs/vertebra-db/src/arrow_shm.rs
    title: "write_shm_arrow_region_unregistered shared-memory Arrow frame writer"
  - id: db-dialer
    resource: src/rs/vertebra-db/src/dialer.rs
    title: "Bundled AWS RDS Global Root CA PEM helper"
  - id: redis-crate
    resource: src/rs/vertebra-redis/Cargo.toml
    title: "Non-SQL companion crate layout precedent"
  - id: redis-pyproject
    resource: src/rs/vertebra-redis/pyproject.toml
    title: "Maturin wheel include and sibling stub exclude precedent"
  - id: redis-py-client
    resource: src/rs/vertebra-redis/src/py_client.rs
    title: "PyO3 completion drainer attribute and py.detach GIL release precedent"
  - id: mssql-arrow
    resource: src/rs/vertebra-mssql/src/arrow_export.rs
    title: "VTBARROW ShmRegion IPC encoding and zero-row RecordBatch handoff precedent"
  - id: driver-common
    resource: src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig
    title: "Base configuration contract and dialect tag constants"
  - id: driver-init
    resource: src/py/vertebra/db/driver/__init__.py
    title: "Lazy re-export map for dialect tag constants"
  - id: registry
    resource: src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES
    title: "Configuration registry tuple driving URL scheme dispatch"
  - id: cloud-auth
    resource: src/py/vertebra/db/driver/_cloud_auth.py::DatabaseTokenProvider
    title: "Protocol for short-lived cloud authentication token providers"
  - id: check-extras
    resource: tools/scripts/check_extras.py
    title: "Bidirectional parity between optional imports and pyproject extras"
  - id: wheel-builder
    resource: tools/scripts/build_ci_wheels.py
    title: "CI wheel build list and standalone isolation check definitions"
  - id: optional-wheel-tests
    resource: src/py/tests/unit/db/test_optional_driver_wheels.py
    title: "Sibling wheel manifest exclusion assertions"
  - id: packaging-tests
    resource: src/py/tests/unit/build/test_packaging_and_pgo.py
    title: "Exact maturin exclude list and check_extras parity tests"
  - id: unified-contracts
    resource: src/py/tests/unit/db/test_db_unified_driver_contracts.py
    title: "Dialect tag count and uniqueness assertion test"
  - id: conformance
    resource: src/py/tests/integration/db/test_driver_conformance.py::CacheConformanceSpec
    title: "Non-SQL conformance specification template"
  - id: conftest
    resource: src/py/tests/conftest.py
    title: "Candidate pytest-databases Docker fixture plugin list"
  - id: integration-conftest
    resource: src/py/tests/integration/conftest.py
    title: "Integration config and driver fixture factories"
  - id: adr-004
    resource: .agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "Optional driver wheels and shared-memory capsule ownership"
  - id: crate-mongodb
    resource: https://crates.io/crates/mongodb/3.10.2
    title: "Official MongoDB Rust driver 3.10.2 (Apache-2.0)"
  - id: crate-bson
    resource: https://crates.io/crates/bson/3.1.0
    title: "BSON 3.1.0 encoding and decoding crate (MIT)"
---

# Native MongoDB Driver Wheel (`ch02-mongodb`)

<!-- truth: start -->
- Users install pure-Rust MongoDB support through the `mongodb` extra with zero external C libraries [^root-spec] [^adr-004].
- `vertebra-mongodb` pins `vertebra-core==<current>`, where `<current>` is `[tool.bumpversion].current_version` (`0.11.0` at `ca4b96e4`) [^root-pyproject].
- `vertebra._mongodb` pins `mongodb = "=3.10.2"` (`rustls-tls-aws-lc`, `dns-resolver`, `compat-3-3-0`, `bson-3`) and `bson = "=3.1.0"` (`serde`, `serde_json-1`) [^crate-mongodb] [^crate-bson].
- Default builds enable neither `ring` nor system `krb5`; `aws-auth` (`MONGODB-AWS`) stays an optional Cargo feature [^root-spec].
- `vertebra-mongodb` omits `vertebra-db/dialer` (it pulls `rcgen` and `ring`) and loads AWS RDS CA roots from `vertebra._vertebra.aws_rds_root_ca_pem()` [^db-cargo] [^db-dialer].
- `vertebra._mongodb` declares `gil_used = false`, releases the GIL with `py.detach`, and uses drainer attribute `_vertebra_mongodb_completion_drainer` [^adr-004] [^redis-py-client].
- `MongoDBConfig` uses `MONGODB_DIALECT_TAG = 14`, URL schemes `mongodb` and `mongodb+srv`, and a `5000` ms server selection timeout [^driver-common] [^registry].
- Amazon DocumentDB hosts (`*.docdb.amazonaws.com`, `*.docdb.amazonaws.com.cn`) get the bundled RDS CA and `retry_writes=False` unless set explicitly.
- Engine `close()` calls `client.shutdown().immediate(true)` so open cursor handles never block shutdown [^crate-mongodb].
- `SyncMongoDBDriver` and `AsyncMongoDBDriver` expose a document and command API instead of SQL driver base classes [^root-spec] [^conformance].
- Arrow export hands off producer-owned `vertebra.ShmCapsule` `ArrowCursor` objects and keeps explicit schemas on zero-row results [^db-py-async] [^mssql-arrow].
- `DocumentConformanceSpec` mirrors `CacheConformanceSpec` and wires `pytest_databases.docker.mongodb` (`vtb_mongodb_config`) [^conformance] [^conftest].
<!-- truth: end -->

## 1. Specification, Context & Provenance

Python applications gain a pure-Rust MongoDB companion wheel for MongoDB, MongoDB Atlas, Amazon DocumentDB, Azure Cosmos DB for MongoDB, Percona Server for MongoDB, and Oracle REST Data Services MongoDB endpoints [^research-dossier]. Installing `vertebra-core[mongodb]` adds `vertebra._mongodb`, its fail-loud stub `vertebra/_mongodb.pyi`, and lazy adapter modules under `src/py/vertebra/db/adapters/mongodb/` [^root-spec].

This chapter runs after `ch01-databricks`, which assigns `DATABRICKS_DIALECT_TAG = 13`, adds `vertebra-databricks`, and adds `_databricks.pyi` to every shared exclude list and test [^root-spec]. Line ranges come from workspace inspection at commit `ca4b96e4`; crate facts come from crates.io metadata for `mongodb` `3.10.2` and `bson` `3.1.0` [^crate-mongodb] [^crate-bson].

### 1.1 Chapter Scope

- Companion Rust crate `src/rs/vertebra-mongodb/` compiled as `vertebra._mongodb` with `gil_used = false`.
- Fail-loud stub `src/py/vertebra/_mongodb.pyi` verified by `mypy.stubtest`.
- Non-SQL Python adapter under `src/py/vertebra/db/adapters/mongodb/`.
- Typed BSON wrappers, `encode_bson`, `decode_bson`, `bson_size`, and `bson_type_name`.
- Arrow IPC `ShmRegion` export (`ArrowCursor` via `vertebra.ShmCapsule`) from projected or explicitly typed documents.
- Authentication: `SCRAM-SHA-256`, `SCRAM-SHA-1`, `MONGODB-X509`, `PLAIN`, caller-supplied `MONGODB-OIDC`, and optional `aws-auth`.
- DocumentDB defaults: bundled AWS RDS CA and `retry_writes=False`.
- Shared repository wiring: extras, version pins, sibling excludes, Makefile, CI, release, fixtures, docs, and packaging tests.

### 1.2 Code Analysis & Seam Summary

| Area | Files Examined | Public Seam |
| --- | --- | --- |
| Workspace Cargo config | `src/rs/Cargo.toml:1-116` | Workspace members and pinned versions |
| Shared DB crate | `src/rs/vertebra-db/Cargo.toml:51-97` | `dialer` pulls `rcgen` -> `ring`, so omit `dialer` |
| Shared async bridge | `src/rs/vertebra-db/src/py_async.rs:15-110` | `block_on_db`, `spawn_rust_db_task_with_attr`, `construct_py_arrow_cursor` |
| Shared errors | `src/rs/vertebra-db/src/py_errors.rs:217-279` | `resolve_db_exceptions`, `instantiate_db_exc` |
| Arrow SHM writer | `src/rs/vertebra-db/src/arrow_shm.rs:105-135` | `write_shm_arrow_region_unregistered` (line `111`) |
| Arrow SHM precedent | `src/rs/vertebra-mssql/src/arrow_export.rs:15-35` | `next_shm_name("/vtb-ms", '-')` usage |
| AWS RDS CA roots | `src/rs/vertebra-db/src/dialer.rs:33-37` | `aws_rds_root_ca_pem` exposed via `vertebra._vertebra` |
| Non-SQL crate model | `src/rs/vertebra-redis/Cargo.toml:1-31` | Companion crate structure |
| Wheel manifest model | `src/rs/vertebra-redis/pyproject.toml:37-60` | `[tool.maturin]` include and exclude |
| Version source | `pyproject.toml:420-645` | `current_version` and `[[tool.bumpversion.files]]` |
| Dialect tags | `src/py/vertebra/db/driver/_common.py:25-54` | Sequential tag constants |
| URL registry | `src/py/vertebra/db/registry.py:67-134` | `REGISTERED_CONFIG_TYPES`, `SCHEME_REGISTRY` |
| Extras parity | `tools/scripts/check_extras.py:96-170` | Every `extra=` needs a declared extra and vice versa |
| Sibling exclusions | `src/py/tests/unit/db/test_optional_driver_wheels.py:47-61` | `SIBLING_WHEEL_MANIFESTS`, `sibling_stubs` |
| Exclude equality | `src/py/tests/unit/build/test_packaging_and_pgo.py:654-713` | Exact `other_stubs` list per manifest |
| Conformance template | `src/py/tests/integration/db/test_driver_conformance.py:364-383` | `CacheConformanceSpec` |

## 2. Requirements, Concrete Contracts & Architecture

This chapter fulfills parent requirements **REQ-01** through **REQ-06** and **REQ-20** through **REQ-24** [^root-spec]:

- **REQ-01 (Wheel Isolation):** `src/rs/vertebra-mongodb/pyproject.toml` pins `vertebra-core==<current>`, includes only `vertebra/_mongodb.pyi`, and excludes `.py`, `.so`, `py.typed`, and sibling stubs in sorted order [^redis-pyproject]. Every sibling manifest excludes `**/py/vertebra/_mongodb.pyi` between `_duckdb.pyi` and `_mssql.pyi` [^optional-wheel-tests] [^packaging-tests].
- **REQ-02 (Free-Threaded Safety):** `#[pymodule(gil_used = false)] fn _mongodb` runs on `3.14t` and `3.15t`. Blocking calls use `py.detach`; async completions use `_vertebra_mongodb_completion_drainer` [^redis-py-client].
- **REQ-03 (Canonical Exceptions & Arrow Capsules):** Errors map to `vertebra._vertebra` classes through `resolve_db_exceptions` [^db-py-errors]. Arrow cursors use `construct_py_arrow_cursor` with producer-owned `vertebra.ShmCapsule` cleanup [^db-py-async].
- **REQ-04 (Registry & Dialect Tag):** `MONGODB_DIALECT_TAG: Final[int] = 14` lives in `_common.py`, re-exports from `vertebra.db.driver` [^driver-init], and passes uniqueness checks [^unified-contracts]. `MongoDBConfig` registers for `mongodb` and `mongodb+srv` [^registry].
- **REQ-05 (Stubs & Metadata Parity):** `vertebra._mongodb` passes `mypy.stubtest`, `check_extras.py` [^check-extras], `check_package_metadata.py`, CI wheel checks [^wheel-builder], `make mongodb-test`, and `make mongodb-wheel-check`.
- **REQ-06 & REQ-20 (TLS Provider & Dependency Isolation):** `mongodb = "=3.10.2"` uses `default-features = false` with `rustls-tls-aws-lc`, `dns-resolver`, `compat-3-3-0`, and `bson-3`. `bson = "=3.1.0"` enables `serde` and `serde_json-1` for `into_relaxed_extjson()`. `cargo tree -p vertebra-mongodb -e normal -i ring` prints no `ring v` line.
- **REQ-21 (Document & Command API):** Drivers inherit `CommonDriverMixin[MongoDBConfig]` and expose `ping`, `run_command`, `run_raw_command`, `run_cursor_command`, `aggregate`, `find`, `list_databases`, `list_collections`, `list_collection_names`, and raw batch cursors.
- **REQ-22 (Typed BSON & Arrow):** Export `ObjectId`, `Decimal128`, `Int64`, `Int32`, `BsonBinary`, `BsonTimestamp`, `BsonRegex`, `MinKey`, `MaxKey`, `BsonJavaScript`, `BsonSymbol`, and `BsonUndefined`. Export the four BSON functions plus `find_arrow`, `aggregate_arrow`, and cursor `to_arrow(schema=None)`.
- **REQ-23 (Auth, TLS & Compatible Services):** Support the five built-in mechanisms and OIDC via callback or `DatabaseTokenProvider` [^cloud-auth]. DocumentDB hosts get the bundled RDS CA and `retry_writes=False` unless set explicitly. Reject `tls_profile="strict"` with `ImproperConfigurationError`. Reject `tls_allow_invalid_hostnames=True` and `GSSAPI` with `NotSupportedError`.
- **REQ-24 (Document Conformance):** Register `pytest_databases.docker.mongodb`, add `"mongodb"` to `ConformanceGate.SUPPORTED_ENGINES`, add `vtb_mongodb_config` and `vtb_mongodb_driver` [^integration-conftest], and add `DocumentConformanceSpec`.

### Module Layout

```text
src/rs/vertebra-mongodb/
  Cargo.toml, pyproject.toml, build.rs, README.md
  src/
    lib.rs             # #[pymodule(gil_used = false)] fn _mongodb, __all__
    error.rs           # MongoError -> canonical exceptions
    bson_types.rs      # ObjectId, Decimal128, Int64, Int32
    bson_markers.rs    # BsonBinary, BsonTimestamp, BsonRegex, BsonJavaScript, BsonSymbol, MinKey, MaxKey, BsonUndefined
    bson_encode.rs     # py_to_bson, encode_bson, bson_size, bson_type_name
    bson_decode.rs     # DecodeOptions, bson_to_py, decode_bson
    tls_ca.rs          # TempCaFile (0600, unlink on Drop), resolve_bundled_aws_rds_ca_pem
    oidc.rs            # Callback::machine bridge, py_return_to_idp_response
    config.rs          # MongoClientConfig, validate, build_client_options
    arrow_schema.rs    # ArrowColumnType, ArrowFieldSpec, schema parsing and inference
    arrow_export.rs    # Documents -> RecordBatch -> VTBARROW ShmRegion (/vtb-mg-*)
    cursor.rs          # MongoCursorHandle over Cursor<RawDocumentBuf>
    engine.rs          # MongoEngine over mongodb::Client
    py_cursor.rs       # SyncMongoDBCursor, AsyncMongoDBCursor, drainer attribute
    py_raw_cursor.rs   # SyncMongoDBRawCursor, AsyncMongoDBRawCursor
    py_client_args.rs  # Shared constructor argument conversion
    py_sync_client.rs  # SyncMongoDBClient
    py_async_client.rs # AsyncMongoDBClient

src/py/vertebra/
  _mongodb.pyi
  db/adapters/mongodb/
    __init__.py, config.py, core.py, _sync.py, _async.py, driver.py
```

### Error Code Mapping Contract

| MongoDB Condition / Code | Canonical Exception | `is_transient` |
| --- | --- | --- |
| Invalid URI, zero timeout, conflicting TLS or auth options, `tls_profile="strict"` | `ImproperConfigurationError` | `false` |
| Network error, DNS SRV error, server selection timeout | `ConnectionFailure` | `true` |
| Codes `18`, `13`, OIDC callback error | `OperationalError` | `false` |
| Codes `11000`, `11001`, `12582` | `IntegrityError` | `false` |
| Codes `50`, `11601`, `11602` | `QueryCancelledError` | `true` |
| Code `112` or `TransientTransactionError` label | `SerializationFailure` | `true` |
| Code `26` | `NotFoundError` | `false` |
| Codes `115`, `303`, `GSSAPI`, `MONGODB-AWS` without `aws-auth`, `tls_allow_invalid_hostnames=True` | `NotSupportedError` | `false` |
| Codes `2`, `9`, `14`, `59` | `ProgrammingError` | `false` |
| BSON codec failure, integer overflow, document over `16 MiB` | `DataError` | `false` |
| Closed client or cursor | `InterfaceError` | `false` |
| Other server command error | `OperationalError` | `false` |

### Non-Goals / Out-of-Scope

- SQLSpec, ADK, Litestar, and events store extensions for MongoDB.
- Client-side field-level encryption and Queryable Encryption.
- System Kerberos (`gssapi-auth` / `krb5`) in default wheels.
- GridFS and change-stream adapters.
- `aws-auth` in default PyPI wheels.
- Automatic CA injection for DocumentDB Elastic clusters (`*.docdb-elastic.amazonaws.com`). Those clusters use publicly trusted certificates, and rustls `ca_file_path` replaces the root store. Callers pass `tls_ca_file` explicitly when needed.

### Failure Modes / Invariants

- **`ring` via `vertebra-db/dialer`:** `dialer` pulls `rcgen` `0.14.11`, which depends on `ring` [^db-cargo]. `vertebra-mongodb` enables only `pyo3`, `rustls-provider`, and `arrow-shm`.
- **CA PEM file leak:** `TlsOptions` reads CAs from `ca_file_path`. `TempCaFile` writes mode `0600` via `create_new(true)` and unlinks on `Drop` after the last `MongoEngine` handle releases.
- **Shutdown hang:** `mongodb` `3.10.2` `Client::shutdown()` waits for live cursors and sessions. `MongoEngine::close` uses `shutdown().immediate(true)`, so close returns even while a `MongoCursorHandle` lives.
- **Credential exposure:** `redact_uri` masks URL passwords. `MongoDBConfig.__repr__` masks `password` and `tls_ca_pem`.
- **OIDC GIL deadlock:** the `Callback::machine` closure runs Python inside `tokio::task::spawn_blocking` plus `Python::attach`, never on a Tokio worker.
- **Exclude list equality:** `test_optional_extension_pyproject_isolation_and_bundler_extra` compares exclude lists exactly [^packaging-tests]. Sibling excludes and the test's `other_stubs` change in one task (`t30`).
- **Extras parity:** `check_extras.py` fails when `extra="mongodb"` exists without a declared extra, or the reverse [^check-extras]. `core.py` and the root `mongodb` extra land together in `t24`.
- **Zero-row schema loss:** empty results emit an Arrow IPC stream with every declared field from `schema` or `projection`.
- **SHM cleanup:** dropping an `ArrowCursor` early or failing mid-export fires the `ShmCapsule` destructor and unmaps the `/vtb-mg-*` region [^db-arrow-shm].

### Open Decisions

- **`aws-auth` default:** `(Recommended)` keep `aws-auth` optional so default wheels exclude AWS SDK crates. Alternative: enable it in default wheels.

## 3. Documentation & OKF Knowledge Plan

- `[0/4 files documented]` `t35` updates `.agents/skills/review-core/references/areas.toml`, `docs/reference/native-stubs/index.md`, and `docs/reference/native-stubs/data.md`; `t36` updates `AGENTS.md`.
- `t02` writes `src/rs/vertebra-mongodb/README.md` for `tools/scripts/check_package_metadata.py`.
- Root spec closeout refreshes `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` and ADR-004 extension counts.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Owning Tasks | Verification Strategy | Canonical Check |
| --- | --- | --- | --- |
| REQ-01 | `t02`, `t30`, `t31` | `static_validation` | `test_optional_driver_wheels.py`, `test_packaging_and_pgo.py`, `make mongodb-wheel-check` |
| REQ-02 | `t01`, `t14`, `t15`, `t17`, `t18`, `t21` | `behavior_tdd` | `GIL_USED is False`, drainer attribute tests, `test_freethreaded_gil.py` |
| REQ-03 | `t03`, `t11`, `t14` | `behavior_tdd` | `error::tests`, `arrow_export::tests`, `py_cursor::tests` |
| REQ-04 | `t22`, `t23`, `t29` | `behavior_tdd` | `test_mongodb_config.py`, `test_db_unified_driver_contracts.py` |
| REQ-05 | `t02`, `t20`, `t24`, `t31`, `t32` | `static_validation` | `mypy.stubtest vertebra._mongodb`, `check_extras.py`, `check_package_metadata.py` |
| REQ-06, REQ-20 | `t01`, `t09` | `static_validation` | `cargo tree -e normal -i ring` has no `ring v` line, `config::tests` |
| REQ-21 | `t12`, `t13`, `t15`–`t18`, `t25`–`t28` | `behavior_tdd` | `engine::tests`, `test_mongodb_sync_driver.py`, `test_mongodb_async_driver.py` |
| REQ-22 | `t04`–`t07`, `t10`, `t11`, `t21` | `behavior_tdd` | `bson_*::tests`, `arrow_*::tests`, `test_mongodb_bson.py` |
| REQ-23 | `t08`, `t09`, `t16`, `t23`, `t24` | `behavior_tdd` | `tls_ca::tests`, `oidc::tests`, `config::tests`, `test_mongodb_config.py` |
| REQ-24 | `t33`, `t34` | `integration_acceptance` | `test_driver_conformance.py -k document`, `make db-conformance ENGINE=mongodb` |

## 5. Implementation Plan

Rust modules chain sequentially because each task adds its own `pub mod` line to `src/rs/vertebra-mongodb/src/lib.rs`. Parallel start: `t01` and `t22`. After `t02`, `t30` runs beside the Rust chain. After `t22`, `t23` runs beside the Rust chain. `t25` and `t27` run together, as do `t32`, `t33`, `t35`, and `t36` after `t31`.

- [ ] t01 — Register `vertebra-mongodb` crate with TLS-isolated manifest (tasks/t01-crate-workspace-manifest.md)
- [ ] t02 — Add maturin wheel manifest, README, and build script (tasks/t02-wheel-manifest-and-build-script.md)
- [ ] t03 — Map `MongoError` to canonical exceptions (tasks/t03-rust-error-mapping.md)
- [ ] t04 — Add `ObjectId`, `Decimal128`, `Int64`, `Int32` wrappers (tasks/t04-rust-bson-scalar-types.md)
- [ ] t05 — Add binary, timestamp, regex, code, symbol, and marker wrappers (tasks/t05-rust-bson-marker-types.md)
- [ ] t06 — Encode Python values to BSON (tasks/t06-rust-bson-encode.md)
- [ ] t07 — Decode BSON to Python values (tasks/t07-rust-bson-decode.md)
- [ ] t08 — Add `TempCaFile`, RDS CA resolver, and OIDC bridge (tasks/t08-rust-tls-ca-and-oidc.md)
- [ ] t09 — Build `MongoClientConfig` and client options (tasks/t09-rust-client-config.md)
- [ ] t10 — Parse and infer Arrow column schemas (tasks/t10-rust-arrow-schema.md)
- [ ] t11 — Export documents to Arrow IPC `ShmRegion` (tasks/t11-rust-arrow-export.md)
- [ ] t12 — Implement `MongoCursorHandle` (tasks/t12-rust-cursor-handle.md)
- [ ] t13 — Implement `MongoEngine` (tasks/t13-rust-engine.md)
- [ ] t14 — Expose typed PyO3 cursors (tasks/t14-rust-py-typed-cursors.md)
- [ ] t15 — Expose raw PyO3 cursors (tasks/t15-rust-py-raw-cursors.md)
- [ ] t16 — Convert shared client constructor arguments (tasks/t16-rust-py-client-args.md)
- [ ] t17 — Expose `SyncMongoDBClient` (tasks/t17-rust-py-sync-client.md)
- [ ] t18 — Expose `AsyncMongoDBClient` (tasks/t18-rust-py-async-client.md)
- [ ] t19 — Finalize `_mongodb` module exports (tasks/t19-rust-module-exports.md)
- [ ] t20 — Author fail-loud `_mongodb.pyi` stub (tasks/t20-pyi-stub.md)
- [ ] t21 — Add Python BSON runtime and free-threading tests (tasks/t21-python-bson-runtime-tests.md)
- [ ] t22 — Register `MONGODB_DIALECT_TAG = 14` (tasks/t22-dialect-tag-registration.md)
- [ ] t23 — Implement `MongoDBConfig` (tasks/t23-python-config.md)
- [ ] t24 — Implement `core.py` and wire the root `mongodb` extra (tasks/t24-python-core-and-root-pyproject.md)
- [ ] t25 — Implement `SyncMongoDBDriver` commands and lifecycle (tasks/t25-python-sync-driver-commands.md)
- [ ] t26 — Implement `SyncMongoDBDriver` find, aggregate, and Arrow (tasks/t26-python-sync-driver-queries.md)
- [ ] t27 — Implement `AsyncMongoDBDriver` commands and lifecycle (tasks/t27-python-async-driver-commands.md)
- [ ] t28 — Implement `AsyncMongoDBDriver` find, aggregate, and Arrow (tasks/t28-python-async-driver-queries.md)
- [ ] t29 — Export the adapter package and register `MongoDBConfig` (tasks/t29-python-package-and-registry.md)
- [ ] t30 — Exclude `_mongodb.pyi` from sibling wheels with isolation tests (tasks/t30-sibling-excludes-and-isolation-tests.md)
- [ ] t31 — Wire `build_ci_wheels.py` and `Makefile` targets (tasks/t31-wheel-builder-and-makefile.md)
- [ ] t32 — Wire CI and release workflows (tasks/t32-ci-and-release-wiring.md)
- [ ] t33 — Add MongoDB fixtures and offline `DocumentConformanceSpec` (tasks/t33-conformance-fixtures-and-offline-spec.md)
- [ ] t34 — Add live document conformance tests (tasks/t34-live-document-conformance-tests.md)
- [ ] t35 — Update review routing and native stub docs (tasks/t35-review-areas-and-native-stub-docs.md)
- [ ] t36 — Update `AGENTS.md` inventory (tasks/t36-agents-md-inventory.md)

### Fast Chapter Gate (< 60s)

```bash
! cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-mongodb -e normal -i ring 2>/dev/null | grep -q '^ring v'
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --quiet
uv run --no-sync python -m mypy.stubtest vertebra._mongodb
uv run --no-sync pytest src/py/tests/unit/db/test_mongodb_*.py src/py/tests/unit/db/test_optional_driver_wheels.py src/py/tests/unit/build/test_packaging_and_pgo.py -q --tb=short
```

`make lint-all`, `make mongodb-wheel-check`, and `make db-conformance ENGINE=mongodb` run during `/flow:finish`.

## 6. Current State & Remaining Plan Snapshot

- **Status / State:** `stable` / `planned` (`planning_status: complete`, `plan_revision: 3`, `plan_commit: ca4b96e4`).
- **Prerequisite Chapter:** `ch01-databricks` (pending).
- **Completed Tasks:** `0` of `36`.
- **Current Task:** `ch02-mongodb:t01`.
- **Last Reviewed Commit:** none.

[^research-dossier]: `.agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md` — Feasibility study for pure-Rust companion driver wheels.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Parent specification for `ch01-databricks` through `ch04-sybase`.
[^root-pyproject]: `pyproject.toml` — Root extras, uv sources, and `[tool.bumpversion].current_version`.
[^cargo-workspace]: `src/rs/Cargo.toml` — Rust workspace members and pinned dependencies.
[^db-lib]: `src/rs/vertebra-db/src/lib.rs` — Shared database exports and `install_rustls_provider`.
[^db-cargo]: `src/rs/vertebra-db/Cargo.toml` — Feature dependencies including `dialer` -> `rcgen` -> `ring`.
[^db-py-async]: `src/rs/vertebra-db/src/py_async.rs` — Completion bridge and `construct_py_arrow_cursor`.
[^db-py-errors]: `src/rs/vertebra-db/src/py_errors.rs` — Canonical exception cache and builders.
[^db-arrow-shm]: `src/rs/vertebra-db/src/arrow_shm.rs` — `write_shm_arrow_region_unregistered` at line `111`.
[^db-dialer]: `src/rs/vertebra-db/src/dialer.rs` — Bundled AWS RDS root CA PEM accessor.
[^redis-crate]: `src/rs/vertebra-redis/Cargo.toml` — Non-SQL companion crate manifest template.
[^redis-pyproject]: `src/rs/vertebra-redis/pyproject.toml` — Companion wheel packaging manifest template.
[^redis-py-client]: `src/rs/vertebra-redis/src/py_client.rs` — Drainer attribute and `py.detach` pattern.
[^mssql-arrow]: `src/rs/vertebra-mssql/src/arrow_export.rs` — `VTBARROW` shared-memory IPC export precedent.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig` — Base config struct and dialect tags.
[^driver-init]: `src/py/vertebra/db/driver/__init__.py` — Lazy re-export map for dialect tags.
[^registry]: `src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES` — URL scheme registry tuple.
[^cloud-auth]: `src/py/vertebra/db/driver/_cloud_auth.py::DatabaseTokenProvider` — Cloud token provider protocol.
[^check-extras]: `tools/scripts/check_extras.py` — Bidirectional extras parity checker.
[^wheel-builder]: `tools/scripts/build_ci_wheels.py` — CI wheel build and isolation verifier script.
[^optional-wheel-tests]: `src/py/tests/unit/db/test_optional_driver_wheels.py` — Optional driver wheel manifest tests.
[^packaging-tests]: `src/py/tests/unit/build/test_packaging_and_pgo.py` — Exact exclude list and extras parity tests.
[^unified-contracts]: `src/py/tests/unit/db/test_db_unified_driver_contracts.py` — Dialect tag uniqueness test.
[^conformance]: `src/py/tests/integration/db/test_driver_conformance.py::CacheConformanceSpec` — Non-SQL conformance pattern.
[^conftest]: `src/py/tests/conftest.py` — Candidate database fixture plugins.
[^integration-conftest]: `src/py/tests/integration/conftest.py` — Integration fixture factories.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Optional driver wheel and `ShmCapsule` ownership ADR.
[^crate-mongodb]: https://crates.io/crates/mongodb/3.10.2
[^crate-bson]: https://crates.io/crates/bson/3.1.0
