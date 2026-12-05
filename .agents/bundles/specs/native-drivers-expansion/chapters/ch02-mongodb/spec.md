---
type: Chapter
flow_id: native-drivers-expansion
chapter_id: ch02-mongodb
title: "Native MongoDB Driver Wheel"
description: "Deliver optional pure-Rust MongoDB companion wheel vertebra-mongodb, fail-loud _mongodb.pyi stub, non-SQL Python adapter, and DocumentConformanceSpec."
status: draft
state: planned
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters:
  - ch01-databricks
replan_trigger: null
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
current_task: ch02-mongodb:t01
last_verified_checkpoint: null
last_reviewed_commit: 1e737c47
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T19:41:06Z"
tags:
  - feature
  - database
  - drivers
  - mongodb
  - pyo3
  - bson
sources:
  - id: research-dossier
    resource: .agents/bundles/research/native-drivers-for-remaining-engines_20261205.md
    title: "Feasibility dossier for pure-Rust companion driver wheels"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Parent specification defining REQ-01 through REQ-06 and REQ-20 through REQ-24"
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
  - id: wheel-builder
    resource: tools/scripts/build_ci_wheels.py
    title: "CI wheel build list and standalone isolation check definitions"
  - id: optional-wheel-tests
    resource: src/py/tests/unit/db/test_optional_driver_wheels.py
    title: "Sibling wheel manifest exclusion assertions"
  - id: packaging-tests
    resource: src/py/tests/unit/build/test_packaging_and_pgo.py
    title: "Alphabetical maturin exclude order test for optional extensions"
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
- Users install pure-Rust MongoDB support through the `mongodb` extra (`vertebra-mongodb==0.10.0`) with zero external C libraries [^root-spec] [^adr-004].
- Workspace dependencies live in `src/rs/Cargo.toml` [^cargo-workspace], while `vertebra-db` installs the default `aws-lc-rs` provider [^db-lib].
- `vertebra._mongodb` pins `mongodb = "=3.10.2"` (`rustls-tls-aws-lc`, `dns-resolver`, `compat-3-3-0`, `bson-3`) and `bson = "=3.1.0"`, following `vertebra-redis` crate structure [^crate-mongodb] [^crate-bson] [^redis-crate].
- Default builds enable neither `ring` nor system `krb5` (`gssapi-auth`); `aws-auth` (`MONGODB-AWS`) stays an optional Cargo feature [^root-spec].
- `vertebra-mongodb` avoids enabling `vertebra-db/dialer` because `dialer` pulls `rcgen` and `ring`; AWS RDS CA roots load from `vertebra._vertebra.aws_rds_root_ca_pem()` [^db-cargo] [^db-dialer].
- `vertebra._mongodb` declares `gil_used = false`, releases the GIL with `py.detach`, and uses drainer attribute `_vertebra_mongodb_completion_drainer` [^adr-004] [^redis-py-client].
- `MongoDBConfig` uses `MONGODB_DIALECT_TAG = 14` with URL schemes `mongodb` and `mongodb+srv` and a default `5000` ms server selection timeout [^driver-common] [^registry].
- `SyncMongoDBDriver` and `AsyncMongoDBDriver` expose a non-SQL document and command API instead of inheriting SQL driver base classes [^root-spec] [^conformance].
- Arrow export hands off producer-owned `vertebra.ShmCapsule` `ArrowCursor` objects while preserving explicit schemas on zero-row results [^db-py-async] [^mssql-arrow].
- `DocumentConformanceSpec` mirrors `CacheConformanceSpec` and wires `pytest_databases.docker.mongodb` (`vtb_mongodb_config`) into conformance checks [^conformance] [^conftest].
<!-- truth: end -->

## 1. Specification, Context & Provenance

Python applications gain a pure-Rust MongoDB companion wheel compatible with MongoDB, MongoDB Atlas, Amazon DocumentDB, Azure Cosmos DB for MongoDB, Percona Server for MongoDB, and Oracle REST Data Services MongoDB endpoints [^research-dossier]. Installing `vertebra-core[mongodb]` adds `vertebra._mongodb`, its fail-loud PEP 561 stub `vertebra/_mongodb.pyi`, and lazy adapter modules under `src/py/vertebra/db/adapters/mongodb/` [^root-spec].

This chapter depends on `ch01-databricks`, which assigns `DATABRICKS_DIALECT_TAG = 13` and introduces `vertebra-databricks` [^root-spec]. All line ranges and crate facts come from workspace inspection at commit `1e737c47` and crates.io metadata for `mongodb` `3.10.2` and `bson` `3.1.0` [^crate-mongodb] [^crate-bson].

### 1.1 Chapter Scope & Non-Goals

In scope:

- Companion Rust crate `src/rs/vertebra-mongodb/` compiled as `vertebra._mongodb` with `gil_used = false`.
- Fail-loud stub `src/py/vertebra/_mongodb.pyi` verified by `mypy.stubtest`.
- Non-SQL Python adapter under `src/py/vertebra/db/adapters/mongodb/` (`config.py`, `core.py`, `_sync.py`, `_async.py`, `driver.py`, `__init__.py`).
- Typed BSON value wrappers, bidirectional codec, `encode_bson`, `decode_bson`, `bson_size`, and `bson_type_name`.
- Arrow IPC `ShmRegion` export (`ArrowCursor` via `vertebra.ShmCapsule`) from projected or explicitly typed documents.
- Authentication (`SCRAM-SHA-256`, `SCRAM-SHA-1`, `MONGODB-X509`, `PLAIN`, caller-supplied `MONGODB-OIDC` callback, optional feature `aws-auth`).
- Bundled AWS RDS root CA loading for Amazon DocumentDB TLS and `retryWrites=false` for compatible services.
- Shared repository wiring across all 14 shared files plus dialect tag re-exports, sibling manifest exclusions, integration fixtures, and packaging tests.

### 1.2 Code Analysis & Seam Summary

| Area | Files Examined | Public Seam and Dependency Category |
| --- | --- | --- |
| Workspace Cargo config | `src/rs/Cargo.toml:1-116` | Workspace members and pinned Arrow, Tokio, rustls, PyO3 versions |
| Shared DB crate | `src/rs/vertebra-db/Cargo.toml:51-97` | Feature graph; `dialer` pulls `rcgen` -> `ring`, so omit `dialer` |
| Shared async bridge | `src/rs/vertebra-db/src/py_async.rs:15-110` | `block_on_db`, `spawn_rust_db_task_with_attr`, `construct_py_arrow_cursor` |
| Shared errors | `src/rs/vertebra-db/src/py_errors.rs:217-279` | `resolve_db_exceptions`, `instantiate_db_exc` |
| AWS RDS CA roots | `src/rs/vertebra-db/src/dialer.rs:19-37` | `aws_rds_root_ca_pem` exposed via `vertebra._vertebra` |
| Non-SQL crate model | `src/rs/vertebra-redis/Cargo.toml:1-31` | Companion crate structure and `vertebra-db` feature selection |
| Wheel manifest model | `src/rs/vertebra-redis/pyproject.toml:37-60` | `[tool.maturin]` include/exclude patterns |
| Arrow SHM model | `src/rs/vertebra-mssql/src/arrow_export.rs:21-35` | `next_shm_name` and `write_shm_arrow_region_unregistered` |
| Dialect tags | `src/py/vertebra/db/driver/_common.py:25-54` | Sequential tag constants and `BaseDatabaseConfig` |
| Driver re-exports | `src/py/vertebra/db/driver/__init__.py:39-179` | Lazy re-export map for dialect tags |
| URL registry | `src/py/vertebra/db/registry.py:67-134` | `AnyDatabaseConfig`, `REGISTERED_CONFIG_TYPES`, `SCHEME_REGISTRY` |
| Token provider | `src/py/vertebra/db/driver/_cloud_auth.py:83-98` | `DatabaseTokenProvider` protocol |
| Wheel CI script | `tools/scripts/build_ci_wheels.py:50-80` | `COMPANION_PACKAGES` and `STANDALONE_CHECKS` |
| Sibling exclusions | `src/py/tests/unit/db/test_optional_driver_wheels.py:47-61` | `SIBLING_WHEEL_MANIFESTS` and `sibling_stubs` |
| Exclude ordering | `src/py/tests/unit/build/test_packaging_and_pgo.py:655-714` | Exact alphabetical order of excluded `.pyi` entries |
| Tag uniqueness | `src/py/tests/unit/db/test_db_unified_driver_contracts.py:1203-1211` | `len(tags)` and `range(1, N)` assertion |
| Conformance template | `src/py/tests/integration/db/test_driver_conformance.py:364-383` | `CacheConformanceSpec` non-SQL pattern |
| Docker plugin list | `src/py/tests/conftest.py:20-38` | `_CANDIDATE_DB_PLUGINS` fixture registration |
| Fixture factory | `src/py/tests/integration/conftest.py:459-481` | `vtb_redis_config` / `vtb_valkey_config` pattern |

## 2. Requirements, Concrete Contracts & Architecture

This chapter fulfills parent requirements **REQ-01** through **REQ-06** and **REQ-20** through **REQ-24** [^root-spec]:

- **REQ-01 (Companion Wheel Isolation):** `src/rs/vertebra-mongodb/pyproject.toml` pins `vertebra-core==0.10.0`, includes only `vertebra/_mongodb.pyi`, and excludes all `.py`, `.so`, `py.typed`, and sibling `.pyi` files in alphabetical order [^redis-pyproject] [^packaging-tests]. Every sibling companion `pyproject.toml` excludes `**/py/vertebra/_mongodb.pyi` between `_duckdb.pyi` and `_mssql.pyi` [^optional-wheel-tests].
- **REQ-02 (Free-Threaded Safety):** `#[pymodule(gil_used = false)] fn _mongodb` runs safely on free-threaded Python `3.14t` and `3.15t`. Blocking Rust calls detach the GIL via `py.detach`. Async completions use `_vertebra_mongodb_completion_drainer` [^redis-py-client].
- **REQ-03 (Canonical Exceptions & Arrow Capsules):** All driver errors map onto `vertebra._vertebra` exception classes through `resolve_db_exceptions` [^db-py-errors]. Arrow cursors construct via `construct_py_arrow_cursor` using producer-owned `vertebra.ShmCapsule` cleanup callbacks [^db-py-async].
- **REQ-04 (Registry & Dialect Tag):** `MONGODB_DIALECT_TAG: Final[int] = 14` registers in `_common.py`, re-exports from `vertebra.db.driver` [^driver-init], and passes uniqueness assertions [^unified-contracts]. `MongoDBConfig` registers in `REGISTERED_CONFIG_TYPES` for schemes `mongodb` and `mongodb+srv` [^registry].
- **REQ-05 (Fail-Loud Stubs & Metadata Parity):** `vertebra._mongodb` passes `mypy.stubtest`, `check_extras.py`, `check_package_metadata.py`, CI wheel checks [^wheel-builder], `make mongodb-test`, and `make mongodb-wheel-check`.
- **REQ-06 & REQ-20 (TLS Provider & Dependency Isolation):** `vertebra-mongodb` pins `mongodb = "=3.10.2"` with `default-features = false` and features `["rustls-tls-aws-lc", "dns-resolver", "compat-3-3-0", "bson-3"]` plus `bson = "=3.1.0"`. `aws-auth` is optional and disabled by default. `cargo tree -p vertebra-mongodb -i ring` produces zero matches.
- **REQ-21 (Non-SQL Document & Command API):** `SyncMongoDBDriver` and `AsyncMongoDBDriver` inherit `CommonDriverMixin[MongoDBConfig]` (not SQL base classes). They expose `ping`, `run_command`, `run_raw_command`, `run_cursor_command`, `aggregate` (`max_time_ms`, `allow_disk_use`), `find` (`projection`, `sort`, `limit`, `skip`, `max_time_ms`), `list_databases`, `list_collections`, `list_collection_names`, and raw batch cursors.
- **REQ-22 (Typed BSON & Arrow Export):** Export typed PyO3 BSON wrappers (`ObjectId`, `Decimal128`, `Int64`, `Int32`, `BsonBinary`, `BsonTimestamp`, `BsonRegex`, `MinKey`, `MaxKey`, `BsonJavaScript`, `BsonSymbol`, `BsonUndefined`). Export `encode_bson`, `decode_bson`, `bson_size`, and `bson_type_name`. Export Arrow IPC via `find_arrow`, `aggregate_arrow`, and cursor `to_arrow(schema=None)`.
- **REQ-23 (Auth, TLS & Compatible Services):** Support `SCRAM-SHA-256`, `SCRAM-SHA-1`, `MONGODB-X509`, `PLAIN`, and `MONGODB-OIDC` via a caller-supplied Python callback or `DatabaseTokenProvider` [^cloud-auth]. Auto-load `aws_rds_root_ca_pem()` for Amazon DocumentDB hosts (`*.docdb.amazonaws.com`, `*.docdb.amazonaws.com.cn`, `*.docdb-elastic.amazonaws.com`) unless opted out. Reject `tls_profile="strict"` with `ImproperConfigurationError` (`mongodb` `3.10.2` constructs `rustls::ClientConfig` internally) and reject `tls_allow_invalid_hostnames=True` with `NotSupportedError` (`allow_invalid_hostnames` is gated to `openssl-tls`). Support `retry_writes=False`, `load_balanced=True`, and default `server_selection_timeout_ms=5000`.
- **REQ-24 (Document Conformance Suite):** Register `pytest_databases.docker.mongodb` in `src/py/tests/conftest.py`, add `"mongodb"` to `ConformanceGate.SUPPORTED_ENGINES` (and `test_conformance_gate.py`), add `vtb_mongodb_config` and `vtb_mongodb_driver` in `src/py/tests/integration/conftest.py` [^integration-conftest], and add `DocumentConformanceSpec` in `src/py/tests/integration/db/test_driver_conformance.py`.

### Concrete Module Architecture

```text
src/rs/vertebra-mongodb/
  Cargo.toml           # cdylib + rlib (_mongodb), mongodb =3.10.2, bson =3.1.0, optional aws-auth
  pyproject.toml       # maturin wheel config, vertebra-core==0.10.0, alphabetical stub excludes
  build.rs             # pyo3-build-config cfgs and Unix rpath link arg
  README.md            # PyPI package description
  src/
    lib.rs             # #[pymodule(gil_used = false)] fn _mongodb, install_rustls_provider()
    error.rs           # MongoError -> canonical vertebra._vertebra exception hierarchy
    bson_types.rs      # Frozen PyO3 typed BSON wrapper classes
    bson_codec.rs      # py_to_bson, bson_to_py, encode_bson, decode_bson, bson_size, bson_type_name
    config.rs          # MongoClientConfig, TempCaFile (0600 drop guard), OIDC callback bridge
    arrow_export.rs    # BSON documents -> Arrow RecordBatch -> VTBARROW ShmRegion (/vtb-mg-*)
    engine.rs          # Async MongoEngine and typed/raw cursor state over mongodb::Client
    py_cursor.rs       # Sync/AsyncMongoDBCursor and Sync/AsyncMongoDBRawCursor
    py_client.rs       # SyncMongoDBClient and AsyncMongoDBClient

src/py/vertebra/
  _mongodb.pyi         # Fail-loud PEP 561 stub matching _mongodb module exports
  db/adapters/mongodb/
    __init__.py        # lazy_exports map
    config.py          # MongoDBConfig (MONGODB_DIALECT_TAG = 14)
    core.py            # ensure_module loader, OIDC adapter, kwargs builder, schema helper
    _sync.py           # SyncMongoDBDriver
    _async.py          # AsyncMongoDBDriver
    driver.py          # Re-exports SyncMongoDBDriver and AsyncMongoDBDriver
```

### Error Code Mapping Contract

| MongoDB Condition / Code | Canonical Exception | `is_transient` |
| --- | --- | --- |
| Invalid URI, negative timeout, conflicting TLS/auth options | `ImproperConfigurationError` | `false` |
| Network error, DNS SRV error, server selection timeout | `ConnectionFailure` | `true` |
| Codes `18` (`AuthenticationFailed`), `13` (`Unauthorized`), OIDC error | `OperationalError` | `false` |
| Codes `11000`, `11001`, `12582` (duplicate key) | `IntegrityError` | `false` |
| Codes `50` (`MaxTimeMSExpired`), `11601`, `11602` | `QueryCancelledError` | `true` |
| Code `112` (`WriteConflict`) or `TransientTransactionError` label | `SerializationFailure` | `true` |
| Code `26` (`NamespaceNotFound`) | `NotFoundError` | `false` |
| Codes `115`, `303`, `GSSAPI`, `MONGODB-AWS` without `aws-auth` | `NotSupportedError` | `false` |
| Codes `2`, `9`, `14`, `59` (bad value, parse, command not found) | `ProgrammingError` | `false` |
| BSON codec failure, integer overflow, document over `16 MiB` | `DataError` | `false` |
| Closed client or closed cursor operation | `InterfaceError` | `false` |
| Unclassified server command error | `OperationalError` | `false` |

### Non-Goals / Out-of-Scope

- SQLSpec, ADK, Litestar, and events store extensions for MongoDB (tracked in a follow-up spec).
- Client-side field-level encryption (CSFLE) and Queryable Encryption.
- System Kerberos linkage (`gssapi-auth` / `krb5`) inside default wheels.
- GridFS file storage wrappers and change-stream notification adapters.
- Enabling `aws-auth` in default PyPI wheels (`aws-auth` remains opt-in Cargo feature).

### Failure Modes / Invariants

- **Accidental `ring` dependency via `vertebra-db/dialer`:** `vertebra-db` feature `dialer` pulls `rcgen` `0.14.11` which depends on `ring` `0.17.14` [^db-cargo]. `vertebra-mongodb` enables only `["pyo3", "rustls-provider", "arrow-shm"]` and resolves bundled AWS RDS CA PEM from `vertebra._vertebra.aws_rds_root_ca_pem()`.
- **Custom CA PEM file leak:** `mongodb::options::TlsOptions` reads CA certificates from a file path (`ca_file_path`). `TempCaFile` writes PEM bytes with mode `0600` on Unix via `create_new(true)` and unlinks the file on `Drop` when the last `MongoEngine` handle releases.
- **Credential exposure in logs or `repr`:** `redact_uri` masks embedded URL userinfo passwords. `MongoDBConfig.__repr__` masks `password` as `'***'` and `tls_ca_pem` as `'<pem>'`.
- **OIDC callback deadlock on GIL:** `oidc::Callback::machine` runs inside `tokio::task::spawn_blocking` before attaching to Python via `Python::attach`, never blocking a Tokio worker thread while waiting on the GIL.
- **Alphabetical maturin stub exclusions:** `test_optional_extension_pyproject_isolation_and_bundler_extra` compares the exclude list with exact list equality [^packaging-tests]. Every companion manifest keeps `_mongodb.pyi` between `_duckdb.pyi` and `_mssql.pyi`.
- **Zero-row Arrow schema loss:** Empty cursor results emit a valid Arrow IPC stream containing every declared `Field` from explicit `schema` or `projection` metadata.
- **Unlinked SHM capsule cleanup:** Dropping an `ArrowCursor` early or failing mid-export fires the `vertebra.ShmCapsule` destructor callback and unmaps the unregistered `/vtb-mg-*` region.

### Open Decisions

- **MongoDB `aws-auth` feature default:** `(Recommended)` Keep `aws-auth` (`MONGODB-AWS`) as an optional Cargo feature so default `_mongodb` wheels exclude AWS SDK crates. Alternative: enable `aws-auth` in default wheel builds.

## 3. Documentation & OKF Knowledge Plan

- `[0/4 files documented]` Update `.agents/skills/review-core/references/areas.toml`, `docs/reference/native-stubs/index.md`, `docs/reference/native-stubs/data.md`, and `AGENTS.md` in `t25`.
- Create PyPI package overview in `src/rs/vertebra-mongodb/README.md` (`t02`) satisfying `tools/scripts/check_package_metadata.py`.
- Refresh `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` and ADR-004 extension counts during root spec closeout.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Owning Task(s) | Verification Strategy | Canonical Test / Doc Check |
| --- | --- | --- | --- |
| REQ-01 | `ch02-mongodb:t02`, `t17`–`t21`, `t23` | `static_validation`, `integration_acceptance` | `make mongodb-wheel-check`, `test_optional_driver_wheels.py`, `test_packaging_and_pgo.py` |
| REQ-02 | `ch02-mongodb:t01`, `t09`, `t10`, `t15` | `behavior_tdd` | `GIL_USED is False` check, `py.detach` sync path, drainer attr unit tests |
| REQ-03 | `ch02-mongodb:t03`, `t07`, `t09` | `behavior_tdd` | `cargo test -p vertebra-mongodb error::tests`, `arrow_export::tests` |
| REQ-04 | `ch02-mongodb:t12`, `t13`, `t16` | `behavior_tdd`, `static_validation` | `test_mongodb_config.py`, `test_db_unified_driver_contracts.py` |
| REQ-05 | `ch02-mongodb:t02`, `t11`, `t21`, `t22`, `t25` | `static_validation`, `documentation_validation` | `mypy.stubtest vertebra._mongodb`, `check_extras.py`, `check_package_metadata.py` |
| REQ-06 | `ch02-mongodb:t01`, `t06` | `static_validation`, `behavior_tdd` | `cargo tree -p vertebra-mongodb -i ring` zero-match check |
| REQ-20 | `ch02-mongodb:t01`, `t06` | `static_validation`, `behavior_tdd` | `cargo tree` audit for absent `ring` and `krb5`, optional `aws-auth` test |
| REQ-21 | `ch02-mongodb:t08`, `t09`, `t10`, `t14`, `t15` | `behavior_tdd` | `test_mongodb_sync_driver.py`, `test_mongodb_async_driver.py` |
| REQ-22 | `ch02-mongodb:t04`, `t05`, `t07`, `t11` | `behavior_tdd` | `test_mongodb_bson.py`, `bson_codec::tests`, `arrow_export::tests` |
| REQ-23 | `ch02-mongodb:t06`, `t13` | `behavior_tdd` | `config::tests`, `test_mongodb_config.py` (DocumentDB CA, OIDC, `retryWrites=false`) |
| REQ-24 | `ch02-mongodb:t24` | `integration_acceptance` | `test_driver_conformance.py -k mongodb`, `make db-conformance ENGINE=mongodb` |

## 5. Implementation Plan

Note on shared-file ordering: `src/rs/Cargo.toml` updates in sequential entry task `t01` so Cargo workspace inheritance compiles live for every Rust task. `src/py/vertebra/db/driver/_common.py` and `src/py/vertebra/db/driver/__init__.py` update in sequential task `t12` so `config.py` imports `MONGODB_DIALECT_TAG` cleanly during `t13` unit tests. All remaining shared wiring executes sequentially after the driver package completes (`t21`–`t25`). Ready tasks editing separate files (`t14` and `t15`; `t17` through `t20`) run at the same time.

- [ ] t01 — Register `vertebra-mongodb` crate in workspace with TLS-isolated manifest (tasks/t01-crate-workspace-manifest.md)
- [ ] t02 — Add `vertebra-mongodb` maturin wheel manifest, PyPI README, and build script (tasks/t02-wheel-manifest-and-build-script.md)
- [ ] t03 — Implement `MongoError` mapping to canonical Vertebra database exceptions (tasks/t03-rust-error-mapping.md)
- [ ] t04 — Implement PyO3 typed BSON value wrapper classes (tasks/t04-rust-bson-types.md)
- [ ] t05 — Implement bidirectional BSON codec, `encode_bson`, `decode_bson`, `bson_size`, and `bson_type_name` (tasks/t05-rust-bson-codec.md)
- [ ] t06 — Implement `MongoClientConfig`, `TempCaFile`, AWS RDS CA loading, and OIDC callback bridge (tasks/t06-rust-client-config-tls-oidc.md)
- [ ] t07 — Implement BSON-to-Arrow IPC `ShmRegion` exporter preserving explicit zero-row schemas (tasks/t07-rust-arrow-export.md)
- [ ] t08 — Implement async `MongoEngine` and typed or raw cursor state on `mongodb` 3.10.2 (tasks/t08-rust-engine-and-cursors.md)
- [ ] t09 — Expose sync and async typed and raw PyO3 cursor classes (tasks/t09-rust-py-cursors.md)
- [ ] t10 — Expose `SyncMongoDBClient` and `AsyncMongoDBClient` PyO3 classes and module exports (tasks/t10-rust-py-clients.md)
- [ ] t11 — Author fail-loud `vertebra/_mongodb.pyi` stub and BSON runtime unit tests (tasks/t11-pyi-stub-and-bson-tests.md)
- [ ] t12 — Register `MONGODB_DIALECT_TAG = 14` in `_common.py` and `driver/__init__.py` (tasks/t12-dialect-tag-registration.md)
- [ ] t13 — Implement `MongoDBConfig` and `adapters/mongodb/core.py` with unit tests (tasks/t13-python-config-and-core.md)
- [ ] t14 — Implement `SyncMongoDBDriver` non-SQL document driver with unit tests (tasks/t14-python-sync-driver.md)
- [ ] t15 — Implement `AsyncMongoDBDriver` non-SQL document driver with unit tests (tasks/t15-python-async-driver.md)
- [ ] t16 — Export `adapters/mongodb` package and register `MongoDBConfig` in `DatabaseRegistry` (tasks/t16-python-package-and-registry.md)
- [ ] t17 — Exclude `_mongodb.pyi` from `bigquery`, `bundler`, and `duckdb` wheel manifests (tasks/t17-sibling-excludes-group-a.md)
- [ ] t18 — Exclude `_mongodb.pyi` from `mssql`, `mysql`, and `oracle` wheel manifests (tasks/t18-sibling-excludes-group-b.md)
- [ ] t19 — Exclude `_mongodb.pyi` from `postgres`, `redis`, and `spanner` wheel manifests (tasks/t19-sibling-excludes-group-c.md)
- [ ] t20 — Exclude `_mongodb.pyi` from `sqlite`, `storage`, and `valkey` wheel manifests (tasks/t20-sibling-excludes-group-d.md)
- [ ] t21 — Wire `mongodb` extra, `bumpversion` pins, `build_ci_wheels.py`, and `Makefile` targets (tasks/t21-packaging-and-makefile-wiring.md)
- [ ] t22 — Wire `vertebra-mongodb` into CI and release workflows (tasks/t22-ci-and-release-wiring.md)
- [ ] t23 — Exclude `_mongodb.pyi` in `vertebra-databricks` and extend wheel isolation tests (tasks/t23-databricks-exclude-and-wheel-tests.md)
- [ ] t24 — Register `pytest_databases.docker.mongodb` fixture and add `DocumentConformanceSpec` (tasks/t24-docker-fixture-and-conformance.md)
- [ ] t25 — Update review routing, native stub index, and `AGENTS.md` inventory (tasks/t25-docs-and-review-routing.md)

### Chapter Verification Checkpoint

Run these focused checks once after all chapter tasks complete.

```bash
# Verify zero ring dependency edges in default build
test -z "$(cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-mongodb -i ring 2>/dev/null | grep 'ring v')"

# Run scoped Rust tests, stubtest, and Python unit suites
make dev-ext EXT=mongodb && make mongodb-test && make mongodb-wheel-check

# Run read-only lint, typing, metadata, extras, and stubtest checks
make lint-all

# Run live MongoDB container conformance (when Docker is available)
make db-conformance ENGINE=mongodb
```

## 6. Current State & Remaining Plan Snapshot

- **Status / State:** `draft` / `planned` (`planning_status: complete`, `plan_revision: 2`, `plan_commit: 1e737c47`, `state_revision: 1`).
- **Prerequisite Chapter:** `ch01-databricks` (pending).
- **Completed Tasks:** `0` of `25`.
- **Current Task:** `ch02-mongodb:t01`.
- **Last Reviewed Commit:** `1e737c47`.

[^research-dossier]: `.agents/bundles/research/native-drivers-for-remaining-engines_20261205.md` — Feasibility study for pure-Rust companion driver wheels.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Parent specification for `ch01-databricks` through `ch04-sybase`.
[^cargo-workspace]: `src/rs/Cargo.toml` — Rust workspace members and pinned dependencies.
[^db-lib]: `src/rs/vertebra-db/src/lib.rs` — Shared database exports and `install_rustls_provider`.
[^db-cargo]: `src/rs/vertebra-db/Cargo.toml` — Feature dependencies including `dialer` -> `rcgen` -> `ring`.
[^db-py-async]: `src/rs/vertebra-db/src/py_async.rs` — Completion bridge and `construct_py_arrow_cursor`.
[^db-py-errors]: `src/rs/vertebra-db/src/py_errors.rs` — Canonical exception cache and builders.
[^db-dialer]: `src/rs/vertebra-db/src/dialer.rs` — Bundled AWS RDS root CA PEM accessor.
[^redis-crate]: `src/rs/vertebra-redis/Cargo.toml` — Non-SQL companion crate manifest template.
[^redis-pyproject]: `src/rs/vertebra-redis/pyproject.toml` — Companion wheel packaging manifest template.
[^redis-py-client]: `src/rs/vertebra-redis/src/py_client.rs` — Event-loop drainer attribute and `py.detach` pattern.
[^mssql-arrow]: `src/rs/vertebra-mssql/src/arrow_export.rs` — `VTBARROW` shared-memory IPC export precedent.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig` — Base config struct and dialect tags.
[^driver-init]: `src/py/vertebra/db/driver/__init__.py` — Lazy re-export map for dialect tags.
[^registry]: `src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES` — URL scheme registry tuple.
[^cloud-auth]: `src/py/vertebra/db/driver/_cloud_auth.py::DatabaseTokenProvider` — Cloud token provider protocol.
[^wheel-builder]: `tools/scripts/build_ci_wheels.py` — CI wheel build and isolation verifier script.
[^optional-wheel-tests]: `src/py/tests/unit/db/test_optional_driver_wheels.py` — Optional driver wheel manifest tests.
[^packaging-tests]: `src/py/tests/unit/build/test_packaging_and_pgo.py` — Exact alphabetical exclude order test.
[^unified-contracts]: `src/py/tests/unit/db/test_db_unified_driver_contracts.py` — Dialect tag uniqueness test.
[^conformance]: `src/py/tests/integration/db/test_driver_conformance.py::CacheConformanceSpec` — Non-SQL conformance pattern.
[^conftest]: `src/py/tests/conftest.py` — Candidate database fixture plugins.
[^integration-conftest]: `src/py/tests/integration/conftest.py` — Integration fixture factories.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Optional driver wheel and `ShmCapsule` ownership ADR.
[^crate-mongodb]: https://crates.io/crates/mongodb/3.10.2
[^crate-bson]: https://crates.io/crates/bson/3.1.0
