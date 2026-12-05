---
type: Chapter
flow_id: native-drivers-expansion
chapter_id: ch04-sybase
title: "Native SAP ASE Driver Wheel"
description: "Add the optional pure-Rust vertebra-sybase companion wheel speaking clean-room TDS 5.0 with RSA password encryption, TLS, Arrow IPC output, and PEP 249 cursors."
status: draft
state: planned
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters:
  - ch03-db2
replan_trigger: null
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
current_task: ch04-sybase:t01
last_verified_checkpoint: null
last_reviewed_commit: 1e737c47
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T19:45:00Z"
tags:
  - feature
  - database
  - drivers
  - pyo3
  - sybase
  - tds5
sources:
  - id: research-dossier
    resource: .agents/bundles/research/native-drivers-for-remaining-engines_20261205.md
    title: "Feasibility dossier for pure-Rust companion driver wheels"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Multi-chapter specification for four native driver wheels"
  - id: adr-004
    resource: .agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "Optional driver wheels and shared-memory capsule ownership"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native PEP 249 cursors and connection-scoped leases"
  - id: mssql-crate
    resource: src/rs/vertebra-mssql/Cargo.toml
    title: "Reference wire-protocol companion crate manifest"
  - id: mssql-pyproject
    resource: src/rs/vertebra-mssql/pyproject.toml
    title: "Reference companion wheel maturin isolation rules"
  - id: mysql-crate
    resource: src/rs/vertebra-mysql/Cargo.toml
    title: "Existing rsa and sha1 dependency pins used for OAEP auth"
  - id: db-lib
    resource: src/rs/vertebra-db/src/lib.rs
    title: "Shared transport, rustls aws-lc-rs installer, and PyO3 helpers"
  - id: db-connection
    resource: src/rs/vertebra-db/src/connection.rs
    title: "TransportStream, TlsMode, TlsProfile, and ConnectOptions"
  - id: db-py-cursor
    resource: src/rs/vertebra-db/src/py_cursor.rs
    title: "Shared BufferedCursorState and PlanLruCache"
  - id: driver-common
    resource: src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig
    title: "Dialect tags and base database configuration"
  - id: registry
    resource: src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES
    title: "Registered configuration tuple for URL scheme dispatch"
  - id: wheel-builder
    resource: tools/scripts/build_ci_wheels.py
    title: "CI wheel build and standalone archive isolation verifier"
  - id: conformance
    resource: src/py/tests/integration/db/test_driver_conformance.py::EngineConformanceSpec
    title: "Cross-driver SQL conformance specification registry"
  - id: conftest
    resource: src/py/tests/conftest.py
    title: "Pytest database container fixture plugin list"
---

# Native SAP ASE Driver Wheel (`ch04-sybase`)

<!-- truth: start -->
- Users install `vertebra-core[sybase]` to connect to SAP ASE over pure-Rust TDS `5.0` without FreeTDS or ODBC libraries [^research-dossier] [^adr-004].
- `vertebra-sybase` builds `vertebra._sybase` with `gil_used = false`, pins `vertebra-core==0.10.0`, and ships only `vertebra/_sybase.pyi` [^adr-004] [^mssql-pyproject].
- The client is clean-room Rust TDS `5.0` over direct `tokio::net::TcpStream` and `tokio_rustls::TlsConnector` using `vertebra_core::tls::TlsProfile` (`aws_lc_rs`), omitting `vertebra-db/transport` so normal dependencies have zero `ring` or `tiberius` edges [^db-lib] [^research-dossier].
- Dialect tag `SYBASE_DIALECT_TAG = 16` registers `sybase` and `sybases` URL schemes on default port `5000` [^driver-common] [^registry].
- Session bootstrap sends `SET CHAINED OFF; SET QUOTED_IDENTIFIER ON; SET ANSINULL ON; SET TEXTSIZE 2147483647;` so autocommit prevents ASE Error `2762` on DDL.
- RSA password encryption supports `TDS_MSG_SEC_ENCRYPT2` (`14` / `0x0E`), `TDS_MSG_SEC_ENCRYPT3` (`30` / `0x1E`), and `TDS_MSG_SEC_ENCRYPT4` (`35` / `0x23`) via workspace `rsa` `0.9` [^mysql-crate].
- `SyncSybaseCursor`, `AsyncSybaseCursor`, and single-call methods (`fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml`) share one statement runner [^adr-006].
- Arrow IPC output uses `vertebra.ShmCapsule` (`/vtb-sy-<pid>-<seq>`) and preserves explicit column schemas on zero-row results [^adr-004].
- Shared files update in sequential final tasks (`t26` through `t32`) after `ch03-db2` closes [^root-spec].
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Chapter Scope & Non-Goals

Python applications gain a standalone optional wheel (`vertebra-sybase`) for SAP Adaptive Server Enterprise (ASE) over the TDS `5.0` wire protocol [^research-dossier]. Installing `vertebra-core[sybase]` removes C-library dependencies such as FreeTDS and ODBC drivers. The extension supports Python `3.12` through `3.15`, including free-threaded `3.14t` and `3.15t` builds [^adr-004].

This chapter depends on `ch03-db2` because every companion wheel updates the same 14 shared files in sequence [^root-spec]. This chapter delivers:

- A clean-room Rust crate under `src/rs/vertebra-sybase/` compiling to `vertebra._sybase`.
- A fail-loud PEP 561 stub at `src/py/vertebra/_sybase.pyi`.
- A Python adapter package under `src/py/vertebra/db/adapters/sybase/`.
- Offline Tokio loopback TDS `5.0` wire tests plus live `pytest_databases.docker.sybase` (`datagrip/sybase:16.0`) conformance wiring [^conftest] [^conformance].

**Non-Goals / Out-of-Scope:**

- Copying LGPL-licensed protocol source code for TDS `5.0`.
- Reusing `tiberius`, which targets SQL Server TDS `7.x` only [^research-dossier].
- Bulk copy protocol (`bcp`) streaming ingestion and textptr `WRITETEXT` updates.
- Full SQLSpec, ADK, Litestar, and events store integrations (tracked in a follow-up spec) [^root-spec].
- Cloud SQL or Azure Entra dialers, which SAP ASE does not expose.

### 1.2 Code Analysis & Seam Summary

All seams were verified at commit `1e737c47` without connecting to a live SAP ASE server. TDS `5.0` numeric message IDs, tokens, datatype bytes, and `bigdatetime` epoch were verified against Apache-2.0 `SAP/go-dblib`.

| Area | Files Examined | Public Seam and Dependency Category |
| --- | --- | --- |
| Companion layout | `src/rs/vertebra-mssql/Cargo.toml`, `src/rs/vertebra-mssql/pyproject.toml` | Internal reference crate layout and maturin isolation rules [^mssql-crate] [^mssql-pyproject] |
| Shared transport & TLS | `src/rs/vertebra-db/src/connection.rs::TransportStream`, `src/rs/vertebra-db/src/lib.rs::install_rustls_provider` | Internal workspace TCP and `rustls` (`aws_lc_rs`) stream API [^db-connection] [^db-lib] |
| Shared PyO3 cursor & async | `src/rs/vertebra-db/src/py_cursor.rs::BufferedCursorState`, `src/rs/vertebra-db/src/py_async.rs` | Internal cursor buffer, LRU plan cache, completion queue, `ShmCapsule` handoff [^db-py-cursor] |
| OAEP RSA crypto | `src/rs/vertebra-mysql/Cargo.toml` | Existing lockfile dependencies `rsa` `0.9` (`pem`, `sha2`) and `sha1` `0.10` [^mysql-crate] |
| Registry & tags | `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig`, `src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES` | Internal dialect tag table (`SYBASE_DIALECT_TAG = 16`) and scheme map [^driver-common] [^registry] |
| Packaging & CI | `tools/scripts/build_ci_wheels.py::STANDALONE_CHECKS`, `src/py/tests/unit/db/test_optional_driver_wheels.py` | Internal archive isolation verifier and sibling stub exclusion check [^wheel-builder] |
| Conformance | `src/py/tests/conftest.py`, `src/py/tests/integration/db/test_driver_conformance.py::EngineConformanceSpec` | Internal test plugin list and SQL conformance matrix [^conftest] [^conformance] |

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **REQ-01 (Companion Wheel Isolation):** `src/rs/vertebra-sybase/pyproject.toml` pins `vertebra-core==0.10.0`, ships only `vertebra/_sybase.pyi`, and excludes `.py`, `.so`, `py.typed`, `_vertebra.pyi`, and all 15 sibling `.pyi` stubs. All 15 sibling companion manifests exclude `**/py/vertebra/_sybase.pyi` [^adr-004] [^mssql-pyproject].
- **REQ-02 (Free-Threaded Safety):** `#[pymodule(gil_used = false)] pub fn _sybase` releases the GIL during network and codec work via `py.detach` and uses `_vertebra_sybase_completion_drainer` [^adr-004].
- **REQ-03 (Canonical Exceptions & Arrow Capsules):** `_sybase` resolves canonical exceptions and `ArrowCursor` from `vertebra._vertebra` at runtime and transfers Arrow buffers through `vertebra.ShmCapsule` cleanup callbacks [^adr-004].
- **REQ-04 (Registry & Dialect Tag):** `SybaseConfig` sets `SYBASE_DIALECT_TAG = 16`, handles `sybase` and `sybases` URL schemes (default port `5000`), exports `from_url()` and `pool_key()`, and joins `REGISTERED_CONFIG_TYPES` [^driver-common] [^registry].
- **REQ-05 (Fail-Loud Stubs & Metadata Parity):** `src/py/vertebra/_sybase.pyi` and `src/rs/vertebra-sybase/README.md` pass `mypy.stubtest`, `check_extras.py`, `check_package_metadata.py`, and `make sybase-wheel-check` [^wheel-builder].
- **REQ-06 (TLS Provider Policy):** `vertebra-sybase` uses `rustls` with `aws_lc_rs` via `vertebra_core::tls::TlsProfile` (omitting `vertebra-db/transport` and `dialer`) and introduces zero normal-dependency `ring` edges in `cargo tree -e normal -i ring` [^db-lib].
- **REQ-40 (TDS 5.0 Framing, Login & RSA Encryption):** Implement 8-byte big-endian TDS `5.0` packet framing, 512-byte `TDS_LOGIN`, and `TDS_CAPABILITY` (`0xE2`) negotiation. Support direct TLS `1.2` or `1.3` via `tokio-rustls` (`TlsProfile::Strict` supported) plus RSA `TDS_MSG_SEC_ENCRYPT2` (`0x0E` / `14`, reply `0x0F` / `15`), `TDS_MSG_SEC_ENCRYPT3` (`0x1E` / `30`, reply `0x1F` / `31`), and `TDS_MSG_SEC_ENCRYPT4` (`0x23` / `35`).
- **REQ-41 (Session Bootstrap & Transactions):** Default to autocommit by sending `SET CHAINED OFF; SET QUOTED_IDENTIFIER ON; SET ANSINULL ON; SET TEXTSIZE 2147483647;` immediately after login. Open explicit transactions with `BEGIN TRANSACTION` to avoid ASE Error `2762` on DDL.
- **REQ-42 (Batches, Dynamic SQL & Token Parser):** Encode `TDS_LANGUAGE` (`0x21`) batches and `TDS_DYNAMIC` (`0xE7`) / `TDS_DYNAMIC2` (`0x62`) prepared statements. Decode `TDS_ROWFMT` (`0xEE`), `TDS_ROWFMT2` (`0x61`), `TDS_ROW` (`0xD1`, including `TDS_ROW_COLUMNSTATUS` `0x08` prefix), `TDS_DONE` (`0xFD`), `TDS_DONEPROC` (`0xFE`), `TDS_DONEINPROC` (`0xFF`), `TDS_EED` (`0xE5`), `TDS_ERROR` (`0xAA`), `TDS_INFO` (`0xAB`), `TDS_MSG` (`0x65`), `TDS_ENVCHANGE` (`0xE3`), `TDS_RETURNSTATUS` (`0x79`), `TDS_LOGINACK` (`0xAD`), `TDS_CAPABILITY` (`0xE2`), and parameter tokens.
- **REQ-43 (ASE Type Codecs & Zero-Row Arrow Schema):** Decode signed and unsigned integers, `bit`, `float`, `real`, exact `numeric`/`decimal` (ASE sign byte `0` positive, `1` negative, big-endian magnitude), and `money`/`smallmoney`. Decode `char`/`varchar`/`longchar`, `unichar`/`univarchar` (`LONGBINARY` `0xE1` with `usertype` `34`/`35` UTF-16LE), `text`/`unitext`/`image`, and binary types. Decode `date`, `time`, `datetime`, `smalldatetime`, `bigdatetime`, and `bigtime`. Stream Arrow IPC through `ShmCapsule` while emitting the explicit `Schema` on zero-row results.
- **REQ-44 (Cancel, Leases, Helper & Cursors):** Expose `SyncSybaseDriver`, `AsyncSybaseDriver`, `SyncSybaseCursor`, `AsyncSybaseCursor`, and single-call methods (`fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml`) sharing one statement runner [^adr-006]. Provide out-of-band `ATTENTION` (`0x06`) cancel, connection-scoped broker leases (`DIALECT_TAG_SYBASE = 16`), and per-database connection helper `connect_database(database)`.
- **REQ-45 (Loopback Wire & Container Conformance):** Provide an offline Tokio loopback TDS `5.0` wire harness and register `pytest_databases.docker.sybase` (`datagrip/sybase:16.0`, `300` s startup timeout) in conformance fixtures [^conftest] [^conformance].

### 2.2 Concrete Module & Symbol Contracts

**Rust crate layout (`src/rs/vertebra-sybase/src/`):**

- `errors.rs`: `SybaseErrorKind`, `SybaseError`, `sybase_error_to_py`. Maps `TDS_EED` severity `<= 10` as non-fatal warning and `>= 11` as exception.
- `config.rs`: `SybaseClientConfig`, `SybasePasswordEncryption` (`Auto`, `Required`, `Disabled`), `SybaseIsolationLevel`, `SybaseClientConfig::from_dsn`, `with_database`.
- `tds/packet.rs`: `PacketType` (`Query=0x01`, `Login=0x02`, `Rpc=0x03`, `Reply=0x04`, `Attention=0x06`, `Bulk=0x07`, `Normal=0x0F`), `PacketHeader`, `PacketReader`, `PacketWriter`. Default packet size `512` pre-login, negotiated up to `4096` (configurable `512..=65535`). Max single control message cap `64 MiB`.
- `tds/login.rs` & `tds/auth.rs`: `encode_login_packet`, `encode_capability_token`, `RsaChallenge`, `encrypt_rsa_password`, `encode_encrypted_login_reply`. Encrypts `nonce || password_utf8` and clears the temporary plaintext buffer before returning.
- `codecs/mod.rs` & `codecs/numeric.rs`: `SybaseTypeId`, `SybaseColumnMeta`, `SybaseDecimal`, `SybaseCellValue`, integer, float, bit, exact decimal, and money codecs.
- `codecs/text_and_temporal.rs`: Character, UTF-16LE unicode, LOB (`text`/`unitext`/`image`), binary, date/time/datetime/bigdatetime/bigtime codecs, and `cell_to_py`.
- `params.rs`: `SybaseParam`, `rewrite_sybase_placeholders`, `prepare_sql_and_params`, `py_any_to_sybase_param`. Rewrites `?`, `:name`, and `@name` to positional `?` while skipping string literals, quoted identifiers, `--` comments, and `/* */` comments.
- `tds/tokens.rs` & `tds/requests.rs`: `TdsToken`, `TokenStreamReader`, `DoneStatus`, `EnvChange`, `EedMessage`, `encode_language_request`, `encode_dynamic_prepare`, `encode_dynamic_exec`, `encode_dynamic_dealloc`, `encode_attention_packet`.
- `transport.rs`: `SybaseCancelState`, `SybaseCancelHandle`, `SybaseSession` (`connect`, `execute_language`, `prepare_dynamic`, `execute_dynamic`, `dealloc_dynamic`, `begin`, `commit`, `rollback`, `savepoint`, `rollback_to_savepoint`, `send_attention`, `close`).
- `arrow_export.rs`: `next_sybase_shm_name` (`/vtb-sy-<pid>-<seq>`), `column_to_arrow_data_type`, `build_arrow_schema`, `rows_to_record_batch`, `write_sybase_arrow_shm`, `stream_sybase_arrow_shm`. Maps exact `numeric`/`decimal` and `money`/`smallmoney` to `DataType::Decimal128(precision, scale)`.
- `client.rs`: `SybaseClient` with single `execute_statement` runner, LRU prepared statement cache (`vtb_d1`, `vtb_d2`, ...), `select_to_arrow`, `stream_arrow_batches`, `use_database`, `cancel`, `close`.
- `broker.rs`: `DIALECT_TAG_SYBASE: u16 = 16`, `SybaseBrokerBackend` implementing `BrokerEngineBackend`.
- `cursor.rs`: `SyncSybaseCursor`, `AsyncSybaseCursor` wrapping `BufferedCursorState` and calling `SybaseClient::execute_statement`.
- `lib.rs`: `#[pymodule(gil_used = false)] pub fn _sybase`, `SYBASE_COMPLETION_DRAINER_ATTR = "_vertebra_sybase_completion_drainer"`, `PySyncSybaseClient`, `PyAsyncSybaseClient`, `broker_engine_capsule`, `rewrite_sybase_placeholders`.

**Python adapter layout (`src/py/vertebra/db/adapters/sybase/`):**

- `config.py`: `SybaseConfig(BaseDatabaseConfig, frozen=True, gc=False)` with `from_url`, `pool_key`, and `for_database(database: str) -> SybaseConfig`.
- `core.py`: `SYBASE_DIALECT_TAG`, `SybaseCore` (`require_native_module`, `create_sync_rust_client`, `create_async_rust_client`, `normalize_tls_profile`, `rewrite_sybase_placeholders`).
- `_sync.py`: `SyncSybaseDriver(SyncDatabaseDriver[SybaseConfig])` with `connect_database(database: str) -> SyncSybaseDriver` helper and checkout broker lease attachment.
- `_async.py`: `AsyncSybaseDriver(AsyncDatabaseDriver[SybaseConfig])` with `connect_database(database: str) -> AsyncSybaseDriver` helper and shielded rollback on `BaseException`.
- `driver.py` & `__init__.py`: Barrel re-export and `lazy_exports` module map.

### 2.3 Non-Goals & Failure Modes / Invariants

**Non-Goals / Out-of-Scope:** See Section 1.1.

**Failure Modes / Invariants:**

- **ASE Error `2762` (DDL inside chained transaction):** Session bootstrap sends `SET CHAINED OFF` before user SQL runs. Explicit transactions begin only on `BEGIN TRANSACTION`.
- **ASE decimal sign reversal:** Unlike SQL Server TDS `7.x`, SAP ASE stores `0` for positive and `1` for negative with big-endian unsigned magnitude bytes. Codecs reject precision outside `1..=38` or scale greater than precision with `DataError`.
- **Plaintext password downgrade:** When `password_encryption = "required"`, client login sends an empty `lpassword` and aborts with `OperationalError` if the server does not return `TDS_LOG_NEGOTIATE` with RSA challenge parameters.
- **Unverified TLS in strict profile:** `sybases://` defaults `tls_mode` to `verify-full`. `tls_profile = "strict"` enforces `vertebra_db::validate_tls_profile_mode` before dialing.
- **Zero-row Arrow schema loss:** Empty results construct a `RecordBatch::new_empty(schema)` from `TDS_ROWFMT` or `TDS_ROWFMT2` metadata and write a valid `VTBARROW` IPC stream.
- **SHM capsule & lease leaks:** Dropping `ArrowCursor` or cancelling a task triggers producer cleanup callbacks and drops `LeaseGuard`.
- **Attention desynchronization:** Sending `ATTENTION` drains reply tokens until `TDS_DONE` carries `ATTN` (`0x0020`). On read timeout or malformed framing, the session marks itself `broken = true` and closes.
- **Mixed TLS crypto provider:** `cargo tree -p vertebra-sybase -e normal -i ring` must return zero matches.

### 2.4 Open Decisions

| Topic | Options |
| --- | --- |
| SAP ASE CI container image policy | `(Recommended)` Run `datagrip/sybase:16.0` (`300` s startup timeout) in opt-in or nightly CI pending license review. Alternative: run on every full-CI pull request. |
| Default `password_encryption` mode | `(Recommended)` Default to `auto` so servers with `net password encryption reqd` negotiate RSA while local plain containers still connect. Alternative: default to `required`. |

## 3. Documentation & OKF Knowledge Plan

- `[0/4 files documented]` Update `docs/reference/native-stubs/index.md` and `docs/reference/native-stubs/data.md` to add `vertebra._sybase` (`t32`).
- Update `AGENTS.md` crate list, extension count (`17` total), `make sybase-test`, `make sybase-wheel-check`, and `db-conformance` engines (`t32`).
- Update `.agents/skills/review-core/references/areas.toml` to route `src/rs/vertebra-sybase/**` and `src/py/vertebra/_sybase.pyi` under `pyo3-bridge` (`t32`).
- Add `src/rs/vertebra-sybase/README.md` with PyPI package metadata passing `check_package_metadata.py` (`t16`).
- Defer refreshing `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` to spec closeout unless requested earlier.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Owning Tasks | Verification Strategy | Canonical Test / Check |
| --- | --- | --- | --- |
| REQ-01 | `t01`, `t21`–`t25`, `t26`, `t27`, `t31` | `static_validation` | `make sybase-wheel-check`, `test_optional_driver_wheels.py` |
| REQ-02 | `t14`, `t15`, `t20` | `behavior_tdd` | `GIL_USED is False` check and `test_sybase_async_driver.py` |
| REQ-03 | `t02`, `t11`, `t15`, `t19`, `t20` | `behavior_tdd` | Exception class identity and `ShmCapsule` drop unit tests |
| REQ-04 | `t03`, `t18`, `t29` | `behavior_tdd` | `test_sybase_config.py`, `DatabaseRegistry.parse_url` |
| REQ-05 | `t16`, `t26`, `t27`, `t28`, `t32` | `static_validation` | `mypy.stubtest vertebra._sybase`, `check_extras.py`, `check_package_metadata.py` |
| REQ-06 | `t01`, `t03`, `t10`, `t26` | `static_validation` | `cargo tree -p vertebra-sybase -i ring` (zero matches) |
| REQ-40 | `t01`, `t03`, `t04`, `t08`, `t10`, `t17` | `behavior_tdd` | `tds/packet.rs`, `tds/auth.rs`, `tests/loopback_wire.rs` |
| REQ-41 | `t10`, `t17`, `t19`, `t20` | `behavior_tdd` | Bootstrap ordering and Error `2762` loopback tests |
| REQ-42 | `t02`, `t07`, `t09`, `t12`, `t17` | `behavior_tdd` | `tds/tokens.rs`, `params.rs`, `tests/loopback_wire.rs` |
| REQ-43 | `t05`, `t06`, `t07`, `t11`, `t17`, `t19`, `t20` | `behavior_tdd` | `codecs/`, `arrow_export.rs` zero-row schema test |
| REQ-44 | `t03`, `t10`, `t12`–`t15`, `t18`–`t20` | `behavior_tdd` | `cursor.rs`, `broker.rs`, `test_sybase_{sync,async}_driver.py` |
| REQ-45 | `t17`, `t28`, `t30`, `t31` | `integration_acceptance` | `loopback_wire.rs`, `test_sybase_native.py`, `test_driver_conformance.py` |

## 5. Implementation Plan

Tasks `t01` through `t25` edit separate files wherever dependency edges allow parallel workers. `t01` registers `"vertebra-sybase"` in `src/rs/Cargo.toml` and `src/rs/Cargo.lock` with a minimal `src/lib.rs`, so full Rust compilation and tests run in `t15` and `t17`. `t18` registers `SYBASE_DIALECT_TAG = 16` in `_common.py` and `driver/__init__.py` so Python adapter tasks (`t18`–`t20`) run live `pytest`. Tasks `t26` through `t32` run sequentially at the end to update remaining shared repository files.

### Crate Scaffold & Core TDS 5.0 Wire Modules

- [ ] `t01` — Scaffold `vertebra-sybase` manifest, wheel metadata, and build script (`tasks/t01-crate-manifest-and-build-scaffold.md`)
- [ ] `t02` — Implement `SybaseError` classification and PyO3 exception mapping (`tasks/t02-sybase-errors-and-mapping.md`)
- [ ] `t03` — Implement `SybaseClientConfig` and `sybase://` / `sybases://` DSN parser (`tasks/t03-sybase-rust-config.md`)
- [ ] `t04` — Implement clean-room TDS `5.0` packet framing (`tasks/t04-tds5-packet-framing.md`)
- [ ] `t05` — Implement numeric, integer, bit, float, decimal, and money codecs (`tasks/t05-ase-numeric-codecs.md`)
- [ ] `t06` — Implement text, unicode, LOB, binary, and temporal codecs (`tasks/t06-ase-text-and-temporal-codecs.md`)
- [ ] `t07` — Implement placeholder rewriter and Python parameter encoder (`tasks/t07-placeholder-rewriter-and-params.md`)
- [ ] `t08` — Implement TDS `5.0` login, capabilities, and RSA password encryption (`tasks/t08-tds5-login-and-rsa-auth.md`)
- [ ] `t09` — Implement TDS `5.0` token stream parser and request encoders (`tasks/t09-tds5-token-parser-and-requests.md`)
- [ ] `t10` — Implement `SybaseSession` transport, bootstrap, and `ATTENTION` cancel (`tasks/t10-session-transport-and-cancel.md`)
- [ ] `t11` — Implement `VTBARROW` Arrow IPC exporter with zero-row schemas (`tasks/t11-arrow-shm-exporter.md`)
- [ ] `t12` — Implement `SybaseClient` shared statement runner and prepared cache (`tasks/t12-sybase-client-runner.md`)
- [ ] `t13` — Implement `SybaseBrokerBackend` with `DIALECT_TAG_SYBASE = 16` (`tasks/t13-sybase-broker-backend.md`)
- [ ] `t14` — Implement PyO3 `SyncSybaseCursor` and `AsyncSybaseCursor` (`tasks/t14-pyo3-cursors.md`)
- [ ] `t15` — Implement `vertebra._sybase` PyO3 module (`gil_used = false`) (`tasks/t15-pyo3-module-exports.md`)
- [ ] `t16` — Author fail-loud `vertebra/_sybase.pyi` stub and crate `README.md` (`tasks/t16-pyi-stub-and-readme.md`)
- [ ] `t17` — Build offline loopback TDS `5.0` wire server and Rust tests (`tasks/t17-loopback-wire-test-suite.md`)

### Python Adapter Package

- [ ] `t18` — Implement `SybaseConfig`, `SybaseCore`, and config unit tests (`tasks/t18-python-config-and-core.md`)
- [ ] `t19` — Implement `SyncSybaseDriver` and sync unit tests (`tasks/t19-python-sync-driver.md`)
- [ ] `t20` — Implement `AsyncSybaseDriver`, package exports, and async unit tests (`tasks/t20-python-async-driver-and-exports.md`)

### Sibling Wheel Stub Exclusions (Parallel)

- [ ] `t21` — Exclude `_sybase.pyi` from `bigquery`, `bundler`, and `duckdb` manifests (`tasks/t21-exclude-stub-group-a.md`)
- [ ] `t22` — Exclude `_sybase.pyi` from `mssql`, `mysql`, and `oracle` manifests (`tasks/t22-exclude-stub-group-b.md`)
- [ ] `t23` — Exclude `_sybase.pyi` from `postgres`, `redis`, and `spanner` manifests (`tasks/t23-exclude-stub-group-c.md`)
- [ ] `t24` — Exclude `_sybase.pyi` from `sqlite`, `storage`, and `valkey` manifests (`tasks/t24-exclude-stub-group-d.md`)
- [ ] `t25` — Exclude `_sybase.pyi` from `databricks`, `mongodb`, and `db2` manifests (`tasks/t25-exclude-stub-group-e.md`)

### Sequential Shared-File Wiring Chain

- [ ] `t26` — Wire Cargo workspace, lockfile, and root `pyproject.toml` extra (`tasks/t26-wire-cargo-and-pyproject.md`)
- [ ] `t27` — Wire `build_ci_wheels.py` and `Makefile` sybase targets (`tasks/t27-wire-wheel-builder-and-makefile.md`)
- [ ] `t28` — Wire GitHub Actions `ci.yml` and `release.yaml` rows (`tasks/t28-wire-ci-and-release-workflows.md`)
- [ ] `t29` — Wire `SYBASE_DIALECT_TAG = 16` in `_common.py` and `registry.py` (`tasks/t29-wire-dialect-tag-and-registry.md`)
- [ ] `t30` — Wire Sybase container fixture, `ConformanceGate`, and native tests (`tasks/t30-wire-container-fixture-and-native-tests.md`)
- [ ] `t31` — Wire wheel isolation and cross-driver conformance specs (`tasks/t31-wire-wheel-and-conformance-tests.md`)
- [ ] `t32` — Update `areas.toml`, native stub index, and `AGENTS.md` (`tasks/t32-wire-areas-docs-and-agents.md`)

- **Chapter Recovery Checkpoint:** Run targeted engine tests, wheel isolation, and lint checks:

```bash
make dev-ext EXT=sybase
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --quiet
cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-sybase -e normal -i ring
make sybase-test && make sybase-wheel-check && make lint-all
```

## 6. Current State & Remaining Plan Snapshot

- **Chapter state:** `planned` (`status: draft`, `planning_status: complete`, `plan_revision: 2`, `plan_commit: 1e737c47`).
- **Completed tasks:** `0` of `32`.
- **Current task:** `ch04-sybase:t01` (blocked until `ch03-db2` closes and passes review).
- **Last reviewed commit:** `1e737c47`.
- **Note on Rust checks:** `t01` registers `"vertebra-sybase"` in `src/rs/Cargo.toml` with a minimal `src/lib.rs`; full `cargo test -p vertebra-sybase` runs in `t15` and loopback tests run in `t17`.

[^research-dossier]: `.agents/bundles/research/native-drivers-for-remaining-engines_20261205.md` — Feasibility dossier for Databricks SQL, MongoDB, IBM Db2 LUW, and SAP ASE.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Root multi-chapter specification and shared wiring contract.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Companion wheel boundaries and `ShmCapsule` ownership rules.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native PEP 249 cursors and connection-scoped broker leases.
[^mssql-crate]: `src/rs/vertebra-mssql/Cargo.toml` — Reference wire-protocol companion crate layout.
[^mssql-pyproject]: `src/rs/vertebra-mssql/pyproject.toml` — Reference companion wheel maturin include and exclude patterns.
[^mysql-crate]: `src/rs/vertebra-mysql/Cargo.toml` — Existing `rsa` `0.9` and `sha1` `0.10` dependency pins for OAEP auth.
[^db-lib]: `src/rs/vertebra-db/src/lib.rs` — Process-default `aws-lc-rs` crypto provider installer and shared exports.
[^db-connection]: `src/rs/vertebra-db/src/connection.rs` — Shared `TransportStream`, `TlsMode`, `TlsProfile`, and `ConnectOptions`.
[^db-py-cursor]: `src/rs/vertebra-db/src/py_cursor.rs` — Shared `BufferedCursorState` and `PlanLruCache`.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig` — Dialect tags and base config contract.
[^registry]: `src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES` — Configuration class tuple feeding URL scheme dispatch.
[^wheel-builder]: `tools/scripts/build_ci_wheels.py` — CI wheel packaging and standalone archive isolation verifier.
[^conformance]: `src/py/tests/integration/db/test_driver_conformance.py::EngineConformanceSpec` — Cross-driver SQL conformance specification.
[^conftest]: `src/py/tests/conftest.py` — Pytest database container fixture plugin registry.
