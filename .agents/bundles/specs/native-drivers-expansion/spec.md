---
type: Spec
flow_id: native-drivers-expansion
title: "Native Drivers for Databricks SQL, MongoDB, IBM Db2 LUW, and Sybase"
description: "Add four optional pure-Rust companion PyO3 driver wheels with fail-loud type stubs and Python adapters."
status: stable
state: planned
has_chapters: true
chapters:
  - ch01-databricks
  - ch02-mongodb
  - ch03-db2
  - ch04-sybase
current_chapter: ch01-databricks
current_task: "ch01-databricks:t02"
planning_quality: standard
planning_degraded_reason: null
plan_revision: 4
plan_commit: a75234db
state_revision: 1
last_verified_checkpoint: null
last_reviewed_chapter: null
last_reviewed_commit: null
created_at: "2026-12-05T19:36:39Z"
generated: { by: flow/0.36.0, at: "2026-12-06T03:45:00Z" }
verified: []
tags:
  - feature
  - database
  - drivers
  - pyo3
  - databricks
  - mongodb
  - db2
  - sybase
sources:
  - id: research-dossier
    resource: .agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md
    title: "Feasibility dossier for the four pure-Rust driver wheels"
  - id: cargo-workspace
    resource: src/rs/Cargo.toml
    title: "Rust workspace members and pinned dependencies"
  - id: db-lib
    resource: src/rs/vertebra-db/src/lib.rs
    title: "Shared database crate exports and rustls provider installer"
  - id: db-connection
    resource: src/rs/vertebra-db/src/connection.rs
    title: "Shared transport, TLS modes, and stale doc comment on line 36"
  - id: bigquery-crate
    resource: src/rs/vertebra-bigquery/Cargo.toml
    title: "HTTP and Arrow IPC companion crate layout"
  - id: mssql-crate
    resource: src/rs/vertebra-mssql/Cargo.toml
    title: "Wire-protocol companion crate layout"
  - id: oracle-crate
    resource: src/rs/vertebra-oracle/Cargo.toml
    title: "Exact-version pin precedent for a prerelease client crate"
  - id: redis-crate
    resource: src/rs/vertebra-redis/Cargo.toml
    title: "Non-SQL Redis companion crate layout"
  - id: valkey-crate
    resource: src/rs/vertebra-valkey/Cargo.toml
    title: "Non-SQL Valkey companion crate layout"
  - id: driver-common
    resource: src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig
    title: "Dialect tags and base database configuration"
  - id: registry
    resource: src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES
    title: "Registered configuration tuple for URL scheme dispatch"
  - id: conformance
    resource: src/py/tests/integration/db/test_driver_conformance.py::CacheConformanceSpec
    title: "SQL and non-SQL database conformance specs"
  - id: conftest
    resource: src/py/tests/conftest.py
    title: "Pytest database container fixture plugin list"
  - id: wheel-builder
    resource: tools/scripts/build_ci_wheels.py
    title: "Build-once CI wheel staging and isolation verifier"
  - id: adr-004
    resource: .agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "Optional driver wheels and shared-memory capsule ownership"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native PEP 249 cursors and connection-scoped leases"
  - id: drivers-chapter
    resource: .agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
    title: "Existing driver layout and bundled cloud CA roots"
  - id: crate-mongodb
    resource: https://crates.io/crates/mongodb/3.10.2
    title: "Official MongoDB Rust driver 3.10.2"
  - id: crate-bson
    resource: https://crates.io/crates/bson/3.1.0
    title: "BSON encoding and decoding crate 3.1.0"
  - id: crate-justybase-db2
    resource: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
    title: "Pure-Rust DRDA client crate for IBM Db2 LUW"
  - id: release-workflow
    resource: .github/workflows/release.yaml
    title: "Per-package PyPI OIDC Trusted Publisher matrix"
  - id: pypi-warehouse-github-oidc
    resource: https://github.com/pypi/warehouse/blob/main/warehouse/oidc/models/github.py
    title: "PendingGitHubPublisher uniqueness constraint across owner, repo, workflow, and environment"
  - id: rust-oracledb-100
    resource: https://github.com/oracle/rust-oracledb/issues/100
    title: "Open upstream issue requesting Connection::transaction_in_progress()"
  - id: rust-oracledb-101
    resource: https://github.com/oracle/rust-oracledb/issues/101
    title: "Open upstream issue on statement_cache reset when AUTH_MAX_OPEN_CURSORS is absent"
  - id: rust-oracledb-beta6
    resource: https://github.com/oracle/rust-oracledb/releases/tag/v26.0.0-beta.6
    title: "Latest published oracle/rust-oracledb release on crates.io"
---

# Native Drivers for Databricks SQL, MongoDB, IBM Db2 LUW, and Sybase

<!-- truth: start -->
- Users gain four optional pure-Rust driver wheels installed via `databricks`, `mongodb`, `db2`, and `sybase` extras without external C libraries [^research-dossier] [^adr-004].
- Companion PyO3 modules `vertebra._databricks`, `vertebra._mongodb`, `vertebra._db2`, and `vertebra._sybase` declare `gil_used = false` and mark every `#[pyclass]` `frozen, immutable_type` for free-threaded Python `3.14t` and `3.15t` [^adr-004].
- Each wheel pins `vertebra-core` to the current `[tool.bumpversion].current_version` (`0.11.0` at `a75234db`), ships only its own `vertebra/_<engine>.pyi` stub, excludes `.py` and sibling stub files, and verifies isolation via `tools/scripts/verify_wheels.py` [^adr-004] [^wheel-builder].
- Dialect tags advance sequentially: Databricks `13`, MongoDB `14`, Db2 `15`, and Sybase `16` [^driver-common].
- This spec executes after `release-debt-cleanup`, and its chapters run sequentially (`ch01-databricks` -> `ch02-mongodb` -> `ch03-db2` -> `ch04-sybase`) against the post-cleanup `vertebra-db` helpers, shared `_base.py` adapters, `[lints] workspace = true`, mirrored `tests/unit/db/adapters/<engine>/` layout, and variable-driven `Makefile`.
- Every new wheel uses `rustls` with the `aws_lc_rs` provider. `vertebra-db2` also links `ring` because `justybase-db2` uses `ring::rand`, and it installs the `aws_lc_rs` provider before connecting. Pre-existing `ring` edges (`rcgen` in `vertebra-db/dialer`, `tiberius` in `vertebra-mssql`) stay untouched [^db-lib] [^crate-justybase-db2].
- SQL engines (`databricks`, `db2`, `sybase`) expose native PEP 249-shaped cursors; MongoDB exposes a document and command driver API [^adr-006] [^conformance].
- Stale TLS doc comment cleanup in `src/rs/vertebra-db/src/connection.rs` is owned by `release-debt-cleanup` (`ch09-rust-drivers:t20`) [^db-connection].
<!-- truth: end -->

## 1. Specification, Context & Provenance

Python users can connect to Databricks SQL, MongoDB, IBM Db2 LUW, and Sybase through optional pure-Rust wheels. Installing an extra removes system driver dependencies such as ODBC libraries, the IBM CLI driver, or FreeTDS [^research-dossier]. Every extension supports Python `3.12` through `3.15`, including free-threaded `3.14t` and `3.15t` builds.

Vertebra currently ships 13 PyO3 extensions: `vertebra-core` plus 12 companion crates [^cargo-workspace] [^adr-004]. Adding these four wheels brings the total to 17 extensions (1 core plus 16 companions). Each companion delivers three artifacts:

- A Rust crate under `src/rs/vertebra-<engine>/` compiled to `vertebra._<engine>`.
- A fail-loud type stub at `src/py/vertebra/_<engine>.pyi`.
- A Python adapter package under `src/py/vertebra/db/adapters/<engine>/`.

All provenance comes from repository inspection at commit `ca4b96e4`, the upstream crate sources, and the feasibility dossier [^research-dossier]. No live server was queried during planning.

### Engine Overview

| Chapter | Engine | Crate / Wheel | Extra | Extension Module | Dialect Tag | URL Schemes | Upstream Base |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `ch01-databricks` | Databricks SQL | `vertebra-databricks` | `databricks` | `vertebra._databricks` | `13` | `databricks` | In-house (`reqwest` + `arrow-ipc`) |
| `ch02-mongodb` | MongoDB and compatible | `vertebra-mongodb` | `mongodb` | `vertebra._mongodb` | `14` | `mongodb`, `mongodb+srv` | `mongodb = "=3.10.2"`, `bson = "=3.1.0"` |
| `ch03-db2` | IBM Db2 LUW | `vertebra-db2` | `db2` | `vertebra._db2` | `15` | `db2`, `db2s` | `justybase-db2 = "=0.1.0-alpha.3"` |
| `ch04-sybase` | Sybase | `vertebra-sybase` | `sybase` | `vertebra._sybase` | `16` | `sybase`, `sybases` | In-house TDS 5.0 wire client |

### Settled Decisions

- Databricks HiveServer2 Thrift over HTTP ships in `ch01-databricks`, so cluster HTTP paths work at launch.
- MongoDB `MONGODB-AWS` stays behind the optional `aws-auth` Cargo feature; default wheels exclude it.
- Db2 live conformance runs on `amd64` CI runners with `icr.io/db2_community/db2:12.1.5.0` once the image license terms are checked.
- The Sybase container (`datagrip/sybase:16.0`) runs in opt-in or nightly CI.
- Sybase password encryption supports `ENCRYPT4` only.

## 2. Requirements, Concrete Contracts & Architecture

### Shared Cross-Chapter Requirements

- **REQ-01 (Companion Wheel Isolation):** Each companion `pyproject.toml` pins `vertebra-core==<current_version>` (`0.11.0` at `a75234db`), includes only `vertebra/_<engine>.pyi`, excludes `.py`, `py.typed`, and sibling `.pyi` files, and registers in `tools/scripts/verify_wheels.py` [^adr-004].
- **REQ-02 (Free-Threaded Safety & Post-Cleanup Hygiene):** Every `#[pymodule]` sets `gil_used = false`, marks every `#[pyclass]` `frozen, immutable_type`, drops `Py` struct prefixes, uses `[lints] workspace = true`, recovers mutex poison via `unwrap_or_else(PoisonError::into_inner)` / `vertebra_db::py_cursor::lock_state`, releases the GIL around network and decoding work, and uses a distinct event-loop drainer attribute [^adr-004].
- **REQ-03 (Canonical Exceptions, Shared Bases & Streaming Arrow Capsules):** Extensions import exception classes and `ArrowCursor` from `vertebra._vertebra` at runtime, reuse hoisted `vertebra-db` helpers (`py_cursor`, `py_bytes`, `arrow_ffi`, `TempSecretFile`, `LeaseSlot`, `run_sync_with_completion_queue`), and stream Arrow batches into `ShmArrowStreamWriter` (or a lazy native streaming iterator) without pre-allocating simultaneous `/dev/shm` regions [^adr-004]. Python adapters inherit a shared `_<Engine>DriverBase(CommonDriverMixin[<Engine>Config])`, type `broker` against `SyncBrokerLeaseSource | AsyncBrokerLeaseSource | None`, and follow R1–R8 lint rules.
- **REQ-04 (Registry & Dialect Tags):** `BaseDatabaseConfig` subclasses live in `config.py`, export `from_url()` and `pool_key()`, and register in `REGISTERED_CONFIG_TYPES` with unique tags `13` through `16` [^driver-common] [^registry].
- **REQ-05 (Fail-Loud Stubs & Metadata Parity):** Every extension passes `mypy.stubtest`, `tools/scripts/check_extras.py`, `tools/scripts/check_package_metadata.py`, and its `<engine>-wheel-check` target [^wheel-builder].
- **REQ-06 (TLS Provider & Strict Profile Policy):** Default builds of `vertebra-databricks`, `vertebra-mongodb`, and `vertebra-sybase` use `rustls` with `aws_lc_rs` and carry zero normal-dependency `ring` edges [^db-lib]. `vertebra-db2` links `ring` only for `justybase-db2`'s `ring::rand` and calls `vertebra_db::install_rustls_provider()` before every connect and interrupt, because upstream builds `ClientConfig` without naming a provider [^crate-justybase-db2]. Per repository `TlsProfile` rules (`vertebra_core::tls::TlsProfile`), `vertebra-sybase` supports `tls_profile="strict"` (TLS `1.3`, `X25519MLKEM768` then `SECP384R1`), `vertebra-mongodb` and `vertebra-db2` reject `tls_profile="strict"` with `ImproperConfigurationError` because their upstream crates expose no TLS protocol or key-exchange hooks, and `vertebra-databricks` (`reqwest` HTTPS) keeps library defaults.

### Chapter 1: `ch01-databricks` — Databricks SQL (`vertebra._databricks`)

Modeled on `vertebra-bigquery` [^bigquery-crate]. Reuses workspace `reqwest` `0.13` (`rustls` with `aws_lc_rs`), `arrow-ipc = "=60.1.0"`, `arrow-array = "=60.1.0"`, `arrow-buffer = "=60.2.0"`, `arrow-schema = "=60.2.0"`, and `lz4_flex` `0.14` [^cargo-workspace].

- **REQ-10 (Statement Execution REST API v2.0):** Support `POST /api/2.0/sql/statements`, `wait_timeout`, `on_wait_timeout = "CONTINUE"`, status polling, and cancellation via `POST /api/2.0/sql/statements/{statement_id}/cancel`. Rewrite positional `?` markers (outside quotes and comments) to synthetic named `:vtb_p<n>` parameters because REST v2.0 accepts named parameters only.
- **REQ-11 (Result Dispositions & Presigned Links):** Support `EXTERNAL_LINKS` with `format = "ARROW_STREAM"`. Request `result_compression = "LZ4_FRAME"`, which the public API docs do not list; if the server answers HTTP 400 for the field, retry once without it. Decompression follows the response `manifest.result_compression` (absent means none), including multiple link blobs per chunk and `next_chunk_internal_link` / `next_chunk_index` pagination. Support `INLINE` (`format = "JSON_ARRAY"` only) fallback for results up to `25 MiB`. Strip the `Authorization` header on every presigned cloud storage URL download.
- **REQ-12 (HiveServer2 Thrift over HTTP):** Support cluster-style HTTP paths (`/sql/protocolv1/o/...`) via clean-room `TBinaryProtocol` over HTTP (`SPARK_CLI_SERVICE_PROTOCOL_V7 = 42247` / `0xA507` on `client_protocol_i64` field `1282`, `TSparkArrowBatch`, `TSparkArrowResultLink`, columnar `TColumn`, and bound `TSparkParameter` values) alongside SQL warehouse paths (`/sql/1.0/endpoints/<id>`).
- **REQ-13 (Python Token Provider):** Accept a Python bearer-token callback with refresh support covering explicit personal access tokens, OAuth client-credentials at `/oidc/v1/token`, environment or config-file tokens, and CLI token commands with subprocess timeouts.
- **REQ-14 (SQL Cursor & Adapter Surface):** Expose `DatabricksConfig` (`DATABRICKS_DIALECT_TAG = 13`, scheme `databricks`), `SyncDatabricksDriver`, `AsyncDatabricksDriver`, `SyncDatabricksCursor`, and `AsyncDatabricksCursor`. Cursors and single-call methods (`fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml`) share one statement runner [^adr-006].
- **REQ-15 (Loopback & Live Tests):** Provide a `hyper` loopback REST and Thrift test harness plus opt-in live warehouse tests, caching `(token, expires_at)` in Rust and streaming bounded concurrent presigned/Thrift Arrow chunks directly into `ShmArrowStreamWriter`.

### Chapter 2: `ch02-mongodb` — MongoDB (`vertebra._mongodb`)

Modeled on the non-SQL layouts of `vertebra-redis` and `vertebra-valkey` [^redis-crate] [^valkey-crate]. Pins `mongodb = "=3.10.2"` (Apache-2.0) and `bson = "=3.1.0"` (MIT) [^crate-mongodb] [^crate-bson]. Uses `default-features = false` with features `["rustls-tls-aws-lc", "dns-resolver", "compat-3-3-0", "bson-3"]`.

- **REQ-20 (Dependency Isolation):** Keep `aws-auth` (`MONGODB-AWS`) optional. Never enable `ring` or system `krb5` (`gssapi-auth`) in default builds.
- **REQ-21 (Document & Command API):** Expose `MongoDBConfig` (`MONGODB_DIALECT_TAG = 14`, schemes `mongodb`, `mongodb+srv`), `SyncMongoDBDriver`, and `AsyncMongoDBDriver` without forcing SQL base classes. Provide `run_command`, `run_raw_command`, `run_cursor_command`, `aggregate` (`maxTimeMS`, `allowDiskUse`), `find` (projection, sort, limit), `list_databases`, `list_collections`, `list_collection_names`, and raw batch cursors.
- **REQ-22 (Typed BSON & Arrow Export):** Convert typed BSON values faithfully and expose `encode_bson` and `bson_size` for encoded byte-size measurement. Export Arrow IPC via `ArrowCursor` (`ShmCapsule`) when a schema is projected or supplied.
- **REQ-23 (Auth, TLS & Compatible Services):** Support SCRAM, X.509, and PLAIN authentication plus a caller-supplied OIDC token callback. Load bundled AWS RDS CA roots automatically for Amazon DocumentDB instance-based cluster hosts (not `*.docdb-elastic.amazonaws.com`; Elastic Cluster callers pass `tls_ca_file` when needed), and default `retryWrites=false` on those hosts because DocumentDB has no retryable writes [^drivers-chapter]. Reject `tls_profile="strict"` with `ImproperConfigurationError` and `tls_allow_invalid_hostnames=True` with `NotSupportedError` (`rustls` enforces hostname matching). Support `retryWrites=false` for Azure Cosmos DB for MongoDB and `loadBalanced=true` with `PLAIN`/`$external` for Oracle Database API for MongoDB (ORDS). Default server selection timeout to 5 seconds.
- **REQ-24 (Document Conformance Suite):** Add `DocumentConformanceSpec` modeled on `CacheConformanceSpec` and register `pytest_databases.docker.mongodb` in `src/py/tests/conftest.py` [^conformance] [^conftest].

### Chapter 3: `ch03-db2` — IBM Db2 LUW (`vertebra._db2`)

Modeled on `vertebra-mssql` layout and `vertebra-oracle`'s exact-pin prerelease precedent [^mssql-crate] [^oracle-crate]. Pins `justybase-db2 = "=0.1.0-alpha.3"` (MIT, MSRV `1.98.1`, verified on `rustc 1.100.0`) [^crate-justybase-db2].

- **REQ-30 (DRDA Transport & TLS):** Support pure-Rust DRDA/DDM over TCP and TLS `1.2` or `1.3` with custom CA certificates (staged to `0600` temp files for `justybase_db2::Config.ssl_root_ca_path`). Map IBM-style `security` options (including `SSL`). TLS defaults to port `50001`; an explicit port `50000` with TLS is rejected with `ImproperConfigurationError` because upstream silently rewrites it to `50001`. Reject `tls_profile="strict"`, `trust_server_certificate=True`, and custom SNI overrides with `ImproperConfigurationError` because `justybase-db2` `0.1.0-alpha.3` constructs `ClientConfig` internally.
- **REQ-31 (Authentication & Fail-Closed Tokens):** Support SECMEC `3` (`USRIDPWD`), `7` (`USRENCPWD`), and `9` (`EUSRIDPWD`) auto-negotiation, plus SECMEC `11` (`KERBEROS`/`GSSAPI`). Stage caller-supplied GSSAPI token bytes to a `0600` zeroized temp file (`gssapi_token_file`) and fail closed without falling back to password login.
- **REQ-32 (Pooling, Leases & SQL Surface):** Expose `Db2Config` (`DB2_DIALECT_TAG = 15`, schemes `db2`, `db2s`), `SyncDb2Driver`, `AsyncDb2Driver`, `SyncDb2Cursor`, and `AsyncDb2Cursor`. Share one statement runner across cursors and single-call methods (`fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml`), with connection pooling, transactions, prepared SQL, and checkout broker leases [^adr-006].
- **REQ-33 (Streaming Arrow, LOBs & Cancel):** Stream rows through `Db2RowReader` into `ArrowCursor` `ShmCapsule` batches to bypass the upstream `32 MiB` materialized result cap [^crate-justybase-db2]. Support progressive LOB streaming and DRDA SQL interrupt cancellation.
- **REQ-34 (Offline Replay & Container Conformance):** Add offline DRDA replay unit tests and register `pytest_databases.docker.db2` (`icr.io/db2_community/db2:12.1.5.0`, `amd64` only) in conformance tests [^conftest].

### Chapter 4: `ch04-sybase` — Sybase (`vertebra._sybase`)

Modeled on `vertebra-mssql` crate layout only [^mssql-crate]. Does not reuse `tiberius`, which targets SQL Server TDS `7.x` only [^research-dossier]. Implemented as clean-room Rust TDS `5.0` over direct `tokio::net::TcpStream` and `tokio_rustls::TlsConnector` using `vertebra_core::tls::TlsProfile` (`aws_lc_rs`). The crate omits the `vertebra-db/transport` feature to avoid `rcgen`'s `ring` dependency, so it defines its own cancel handle and strict-profile check instead of `vertebra_db::connection` types.

- **REQ-40 (TDS 5.0 Framing, Login & Encryption):** Implement TDS `5.0` packet framing, login packet exchange, `TDS_CAPABILITY` (`0xE2`) negotiation, and direct TLS `1.2` or `1.3` with `TlsProfile::Strict` support. Build the 568-byte TDS `5.0` login record field by field from go-dblib's layout (not the 512-byte TDS `4.2` record). For servers with `net password encryption reqd`, implement `TDS_MSG_SEC_ENCRYPT4` (`35` / `0x23`) as go-dblib does: RSA-OAEP with SHA-1, replying with `TDS_MSG_SEC_LOGPWD3`, `TDS_MSG_SEC_REMPWD3` (empty server name), and `TDS_MSG_SEC_SYMKEY`. `ENCRYPT`, `ENCRYPT2`, `ENCRYPT3`, and cipher suites other than `1` fail with `OperationalError`.
- **REQ-41 (Session Bootstrap & Transactions):** Default to autocommit by sending `SET CHAINED OFF; SET QUOTED_IDENTIFIER ON; SET ANSINULL ON; SET TEXTSIZE 2147483647;`. Open explicit transactions via `BEGIN TRANSACTION` to prevent Sybase error `2762` on DDL statements.
- **REQ-42 (Batches, Dynamic SQL & Token Parser):** Support language batches and prepared dynamic SQL (`TDS_DYNAMIC`). Parse `TDS_ROWFMT`, `TDS_ROWFMT2`, `TDS_ROW`, `TDS_DONE`, `TDS_DONEPROC`, `TDS_DONEINPROC`, `TDS_EED`, `TDS_MSG`, `TDS_ENVCHANGE`, and `TDS_RETURNSTATUS`.
- **REQ-43 (Sybase Type Codecs & Zero-Row Arrow Schema):** Support integers, `bit`, `float`, `real`, exact `numeric`/`decimal`, `money`/`smallmoney`, `char`/`varchar`/`unichar`/`univarchar`/`text`/`unitext`, `binary`/`varbinary`/`image`, `date`, `time`, `datetime`, `smalldatetime`, `bigdatetime`, and `bigtime`. Stream Arrow IPC via `ShmCapsule` while preserving explicit schema metadata on zero-row results.
- **REQ-44 (Cancel, Leases, Helper & Cursors):** Expose `SybaseConfig` (`SYBASE_DIALECT_TAG = 16`, schemes `sybase`, `sybases`), `SyncSybaseDriver`, `AsyncSybaseDriver`, `SyncSybaseCursor`, and `AsyncSybaseCursor` sharing one statement runner [^adr-006]. Include out-of-band `ATTENTION` cancel, connection-scoped broker leases, and a per-database connection helper.
- **REQ-45 (Recorded Wire Fixtures & Container Conformance):** Record the login exchange and a multi-type `SELECT` response from the real `pytest_databases.docker.sybase` container (`datagrip/sybase:16.0`, 300 s startup timeout) into checked-in byte fixtures. Offline wire and codec tests decode those recordings, so they catch protocol mistakes that a hand-written test server would share with the client. One `make db-conformance ENGINE=sybase` run on `amd64` is required at `/flow:finish` [^conftest].

### Shared Wiring Contract

Every chapter updates these shared repository files, mostly in sequential final tasks. Sibling companion `src/rs/vertebra-*/pyproject.toml` files also add the new stub exclusion in alphabetical order.

1. `src/rs/Cargo.toml` and `src/rs/Cargo.lock`
2. `pyproject.toml` (optional extras, editable `uv` sources, wheel excludes, `[tool.bumpversion]` pins) and `uv.lock`
3. `tools/scripts/build_ci_wheels.py` and `tools/scripts/verify_wheels.py`
4. `Makefile` (`EXTENSIONS`, `WHEEL_PACKAGES`, `<engine>-test`, `db-conformance`)
5. `.github/workflows/ci.yml` (`db_code` path filter, `stubtest`, conformance matrix where containerized)
6. `.github/workflows/release.yaml` (matrix row with explicit `exports`, sdist loop, smoke check, `upload_pypi`)
7. `src/py/vertebra/db/driver/_common.py` and `src/py/vertebra/db/driver/__init__.py`
8. `src/py/vertebra/db/registry.py`
9. `src/py/tests/unit/db/driver/test_contracts.py` and `src/py/tests/unit/db/test_registry.py`
10. `src/py/tests/unit/build/packaging/test_extension_wheels.py` (alphabetical `other_stubs` list assertion)
11. `src/py/tests/unit/test_freethreaded_gil.py` (`_GIL_EXEMPT_MODULES` and `_IMMUTABLE_PYCLASSES`)
12. `src/py/tests/unit/db/test_optional_driver_wheels.py`
13. `src/py/tests/unit/db/adapters/<engine>/` (`__init__.py` and `mode`-parametrized driver tests)
14. `src/py/tests/conftest.py`, `src/py/tests/integration/conftest.py`, `src/py/tests/integration/conformance_gate.py`, and `src/py/tests/unit/db/test_conformance_gate.py` (containerized engines: `mongodb`, `db2`, `sybase`)
15. `src/py/tests/integration/db/test_driver_conformance.py`
16. `.agents/skills/review-core/references/areas.toml`
17. `docs/reference/native-stubs/index.md` (and `docs/reference/native-stubs/data.md`)
18. `AGENTS.md`

### PyPI First-Release Bootstrap

All four distribution names (`vertebra-databricks`, `vertebra-mongodb`, `vertebra-db2`, `vertebra-sybase`) are available on PyPI (HTTP 404 on 2026-12-05). Each release publishes through `.github/workflows/release.yaml` via OIDC Trusted Publishers with `skip-existing: true` [^release-workflow].

PyPI enforces `_pending_github_oidc_publisher_uc` on `(repository_name, repository_owner, workflow_filename, environment)` without the project name [^pypi-warehouse-github-oidc]. Because every wheel shares `(cofin, vertebra, release.yaml, pypi)`, at most one Pending Publisher can exist at a time. Once a project exists on PyPI, any number of projects can share the same permanent Trusted Publisher.

- **Multiple new drivers in one release (manual bootstrap):** build locally or download the GitHub Release wheels and sdist. Run a one-time `uv publish` or `twine upload` using a temporary PyPI API token, then revoke it. Attach `(cofin, vertebra, release.yaml, pypi)` under each project's `Publishing` settings page on PyPI.
- **One new driver per release (sequential pending publisher):** register one Pending Publisher for that package before releasing. After `release.yaml` creates the project, PyPI converts it to a permanent Trusted Publisher and frees the single pending-publisher entry for the next driver.

### Non-Goals / Out-of-Scope

- Full SQLSpec, ADK, Litestar, and events store extensions for the four new engines (tracked in a follow-up spec).
- Separate `vertebra-oracle` crate upgrade: `oracle/rust-oracledb` remains at `v26.0.0-beta.6` with no MongoDB, BSON, or SODA APIs [^rust-oracledb-beta6]. Open upstream issues `100` and `101` remain unresolved; revisit when `v26.0.0-beta.7` ships [^rust-oracledb-100] [^rust-oracledb-101].
- IBM Db2 for z/OS and IBM i wire compatibility.
- System Kerberos library linkage (`gssapi-auth` / `krb5`) inside the default MongoDB wheel.
- Wrapping or bundling vendor C/ODBC libraries (`ibm_db` CLI, FreeTDS C library).
- Bulk load protocols (Sybase `bcp`, Db2 `LOAD`) and MongoDB client-side field-level encryption.
- Copying LGPL-licensed protocol source code for TDS `5.0`.

### Failure Modes / Invariants

- **Credential leakage on redirects or presigned URLs:** Databricks presigned downloads must never forward the `Authorization` header. Non-2xx storage errors surface through canonical `DatabaseError` subclasses without leaking bearer tokens.
- **Upstream `32 MiB` Db2 materialization cap:** All Db2 query execution routes through streaming `Db2RowReader` so large result sets never truncate or fail on the crate buffer cap.
- **Db2 Kerberos fallback hazard:** If a caller supplies a GSSAPI/Kerberos token and negotiation fails, login aborts immediately with an authentication error. Never fall back to password auth.
- **Mixed TLS crypto providers:** `vertebra-databricks`, `vertebra-mongodb`, and `vertebra-sybase` show zero matches in `cargo tree -e normal -i ring`. `vertebra-db2` compiles both providers, so it installs `aws_lc_rs` as the process default before any TLS handshake; without that call rustls panics on connect.
- **Sybase DDL transaction failure:** Executing DDL inside an implicit chained transaction triggers Sybase error `2762`. Session bootstrap forces `SET CHAINED OFF` before user SQL runs.
- **Zero-row Arrow schema loss:** Empty query results emit a valid Arrow IPC stream containing the column schema from engine metadata.
- **SHM capsule ownership leak:** Dropping an `ArrowCursor` early, cancelling a task, or failing mid-stream triggers the producer cleanup callback and releases the connection broker lease [^adr-004] [^adr-006].
- **Subprocess hangs in Databricks CLI auth:** Every CLI token command (`databricks`, `az`, `gcloud`) enforces a subprocess timeout and kills hung child processes.

## 3. Documentation & OKF Knowledge Plan

- Update `docs/reference/native-stubs/index.md` inside each chapter's shared wiring tasks to document `vertebra._<engine>.pyi`.
- Update `AGENTS.md` crate inventory, extension count, and Makefile target references as each wheel lands.
- Update `.agents/skills/review-core/references/areas.toml` so changed paths route to the owning review area.
- During spec closeout, refresh `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md`, `.agents/bundles/knowledge/domains/data/database-driver-limitations.md`, and ADR-004 wheel counts.
- Record engine-specific caveats in per-engine limitations notes if live conformance uncovers server version quirks.

## 4. Requirement-to-Task Traceability Matrix

Task-level traceability matrices live inside each chapter's `spec.md` under `chapters/ch01-databricks/` through `chapters/ch04-sybase/`.

| Requirement | Owning Chapter | Target Artifact / Seam | Verification Method |
| --- | --- | --- | --- |
| REQ-01 | All (`ch01`–`ch04`) | `src/rs/vertebra-<engine>/pyproject.toml`, `build_ci_wheels.py` | `make <engine>-wheel-check` |
| REQ-02 | All (`ch01`–`ch04`) | `src/rs/vertebra-<engine>/src/lib.rs` | `gil_used = false` assertion and threaded pytest |
| REQ-03 | All (`ch01`–`ch04`) | `vertebra._vertebra` errors and `ShmCapsule` | Unit tests verifying class identity and cleanup |
| REQ-04 | All (`ch01`–`ch04`) | `_common.py`, `registry.py`, `adapters/<engine>/config.py` | URL dispatch and `pool_key()` unit tests |
| REQ-05 | All (`ch01`–`ch04`) | `src/py/vertebra/_<engine>.pyi`, `pyproject.toml` | `make lint-all` (`stubtest`, extras, metadata) |
| REQ-06 | All (`ch01`–`ch04`) | Per-crate `Cargo.toml` dependency graphs | `cargo tree -p vertebra-<engine>` audit |
| REQ-10 | `ch01-databricks` | REST v2.0 client in `vertebra-databricks` | `hyper` loopback submit, poll, and cancel tests |
| REQ-11 | `ch01-databricks` | `EXTERNAL_LINKS`, `LZ4_FRAME`, `INLINE` handlers | Loopback test asserting stripped `Authorization` |
| REQ-12 | `ch01-databricks` | HiveServer2 Thrift over HTTP client | Loopback Thrift framing and path routing tests |
| REQ-13 | `ch01-databricks` | Python token provider module and callback | Unit tests for PAT, OAuth, env/file, CLI timeout |
| REQ-14 | `ch01-databricks` | `SyncDatabricksCursor`, `AsyncDatabricksCursor`, adapter | Shared runner and PEP 249 cursor unit tests |
| REQ-15 | `ch01-databricks` | `vertebra-databricks` tests, Rust token cache, streaming Arrow | `cargo test` and opt-in live pytest suite |
| REQ-20 | `ch02-mongodb` | `src/rs/vertebra-mongodb/Cargo.toml` | `cargo tree` check for absent `ring` and `krb5` |
| REQ-21 | `ch02-mongodb` | `SyncMongoDBDriver`, `AsyncMongoDBDriver`, `_mongodb` | Command, aggregate, find, and cursor tests |
| REQ-22 | `ch02-mongodb` | BSON codec, `encode_bson`, `bson_size`, `ArrowCursor` | Round-trip BSON type, size, and Arrow tests |
| REQ-23 | `ch02-mongodb` | Auth callbacks, RDS CA roots, `retryWrites=false` | Config, TLS root loading, and OIDC callback tests |
| REQ-24 | `ch02-mongodb` | `DocumentConformanceSpec`, `conftest.py` | Live `pytest_databases.docker.mongodb` suite |
| REQ-30 | `ch03-db2` | DRDA transport and `security` option mapper | TLS config and `security=SSL` mapping tests |
| REQ-31 | `ch03-db2` | SECMEC negotiation and GSSAPI token pass-through | Offline replay tests asserting fail-closed auth |
| REQ-32 | `ch03-db2` | `SyncDb2Cursor`, `AsyncDb2Cursor`, pool, broker leases | Cursor, prepared SQL, transaction, and lease tests |
| REQ-33 | `ch03-db2` | `Db2RowReader` -> `ShmCapsule`, LOBs, cancel | Streaming replay tests above `32 MiB` logical rows |
| REQ-34 | `ch03-db2` | Replay fixtures and `conftest.py` plugin entry | `cargo test` and `amd64` Db2 container suite |
| REQ-40 | `ch04-sybase` | TDS `5.0` framing, login record, capabilities, `ENCRYPT4` | Login field-offset and `ENCRYPT4` tests checked against recorded fixtures |
| REQ-41 | `ch04-sybase` | Session bootstrap and explicit `BEGIN TRANSACTION` | Loopback handshake order and DDL transaction tests |
| REQ-42 | `ch04-sybase` | Language batches, `TDS_DYNAMIC`, token parser | Loopback token stream decoder unit tests |
| REQ-43 | `ch04-sybase` | Sybase type codecs and Arrow IPC exporter | Codec matrix and zero-row schema tests |
| REQ-44 | `ch04-sybase` | `ATTENTION` cancel, leases, db helper, cursors | Cancel, lease release, helper, and cursor tests |
| REQ-45 | `ch04-sybase` | Recorded byte fixtures, loopback harness, `conftest.py` entry | Fixture-decoding `cargo test` and one `amd64` container run |

## 5. Implementation Plan

Chapters execute in sequence so each wheel updates shared files once. See [`chapters/index.md`](chapters/index.md) for the live chapter table.

- [ ] `ch01-databricks` — Native Databricks SQL Driver Wheel (`chapters/ch01-databricks/spec.md`)
- [ ] `ch02-mongodb` — Native MongoDB Driver Wheel (`chapters/ch02-mongodb/spec.md`, depends on `ch01-databricks`)
- [ ] `ch03-db2` — Native IBM Db2 LUW Driver Wheel (`chapters/ch03-db2/spec.md`, depends on `ch02-mongodb`)
- [ ] `ch04-sybase` — Native Sybase Driver Wheel (`chapters/ch04-sybase/spec.md`, depends on `ch03-db2`)

### Chapter Authoring Rules

- Size every task worksheet at or below `300` LOC so one worker finishes it in one run.
- Pair production code and its unit tests inside the same task worksheet.
- Reserve standalone test edits only for integration or conformance wiring tasks.
- Give ready tasks inside a chapter separate `files:` and `tests:` lists wherever module boundaries allow.
- Chain each chapter's shared-file wiring as sequential final tasks touching at most 3 shared files per task. The one exception is the task that adds the new stub to every sibling `pyproject.toml` exclude list: it edits all sibling manifests and the packaging tests together, because those tests compare every manifest against one shared list.
- Keep `read_set` entries anchored to narrow `path:start-end` or `path::Symbol` bounds.

### Verification Commands

Each chapter checkpoint is the `< 60s` Fast Chapter Gate. Heavier checks run once at `/flow:finish`.

```bash
# Fast Chapter Gate (per chapter, after `make dev-ext EXT=<engine>`)
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-<engine> --quiet
! cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-<engine> -e normal -i ring 2>/dev/null | grep -q '^ring v'   # databricks, mongodb, sybase
uv run --no-sync python -m mypy.stubtest vertebra._<engine>
uv run --no-sync pytest src/py/tests/unit/db/adapters/<engine>/ -q --tb=short

# /flow:finish only
make lint-all
make <engine>-wheel-check
make db-conformance ENGINE=<engine>   # mongodb, db2 (amd64), sybase (amd64, required)
```

## 6. Current State & Remaining Plan Snapshot

- **Status / State:** `stable` / `planned` at commit `a75234db` (`plan_revision: 4`, `state_revision: 1`, `last_reviewed_commit: null`).
- **Sequencing:** Executes after `release-debt-cleanup` completes so all new crates, adapters, wheel checks, and mirrored test suites build directly on the post-cleanup foundations.
- **Completed Chapters:** `0` of `4` (`146` planned tasks, `0` blocked, `0` deferred).
- **Chapter Task Totals:** `ch01-databricks` (`34` tasks), `ch02-mongodb` (`34` tasks), `ch03-db2` (`33` tasks), and `ch04-sybase` (`45` tasks).
- **Active Chapter:** `ch01-databricks` (`t02` and `t23` ready in parallel).
- **Remaining Chapters:** `ch01-databricks`, `ch02-mongodb`, `ch03-db2`, `ch04-sybase`.

[^research-dossier]: `.agents/bundles/specs/native-drivers-expansion/research/native-drivers-for-remaining-engines_20261205.md` — Feasibility study for Databricks SQL, MongoDB, IBM Db2 LUW, and Sybase.
[^cargo-workspace]: `src/rs/Cargo.toml` — Workspace members and pinned `reqwest`, `rustls`, `arrow-ipc`, `tiberius`, and `lz4_flex` versions.
[^db-lib]: `src/rs/vertebra-db/src/lib.rs` — Process-default `aws-lc-rs` crypto provider installer and shared modules.
[^db-connection]: `src/rs/vertebra-db/src/connection.rs` — Shared transport traits and stale line-36 doc comment mentioning `ring`.
[^bigquery-crate]: `src/rs/vertebra-bigquery/Cargo.toml` — Reference HTTP and Arrow IPC companion crate manifest.
[^mssql-crate]: `src/rs/vertebra-mssql/Cargo.toml` — Reference wire-protocol companion crate manifest.
[^oracle-crate]: `src/rs/vertebra-oracle/Cargo.toml` — Exact-version pin precedent for a prerelease upstream crate.
[^redis-crate]: `src/rs/vertebra-redis/Cargo.toml` — Reference non-SQL companion crate manifest for Redis.
[^valkey-crate]: `src/rs/vertebra-valkey/Cargo.toml` — Reference non-SQL companion crate manifest for Valkey.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig` — Dialect tags `1` through `12` and base config contract.
[^registry]: `src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES` — Configuration class tuple feeding URL scheme dispatch.
[^conformance]: `src/py/tests/integration/db/test_driver_conformance.py::CacheConformanceSpec` — Non-SQL conformance specification template.
[^conftest]: `src/py/tests/conftest.py` — Database container fixture plugin registry.
[^wheel-builder]: `tools/scripts/build_ci_wheels.py` — CI wheel packaging and standalone archive isolation verifier.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Companion wheel boundaries and `ShmCapsule` ownership rules.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native PEP 249 cursor and broker lease rules.
[^drivers-chapter]: `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` — Adapter layouts and bundled AWS RDS CA roots.
[^crate-mongodb]: https://crates.io/crates/mongodb/3.10.2
[^crate-bson]: https://crates.io/crates/bson/3.1.0
[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
[^release-workflow]: `.github/workflows/release.yaml` — Per-package `upload_pypi` matrix using OIDC Trusted Publishers.
[^pypi-warehouse-github-oidc]: https://github.com/pypi/warehouse/blob/main/warehouse/oidc/models/github.py — `PendingGitHubPublisher` unique constraint `_pending_github_oidc_publisher_uc`.
[^rust-oracledb-100]: https://github.com/oracle/rust-oracledb/issues/100 — Open upstream issue requesting `Connection::transaction_in_progress()`.
[^rust-oracledb-101]: https://github.com/oracle/rust-oracledb/issues/101 — Open upstream issue on `statement_cache` reset when `AUTH_MAX_OPEN_CURSORS` is absent.
[^rust-oracledb-beta6]: https://github.com/oracle/rust-oracledb/releases/tag/v26.0.0-beta.6 — Latest published `oracle/rust-oracledb` crate release.
