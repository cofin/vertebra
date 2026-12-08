---
type: Spec
flow_id: native-driver-sybase
title: "Native Sybase Driver Wheel"
description: "Add the optional pure-Rust vertebra-sybase companion wheel speaking clean-room TDS 5.0 with ENCRYPT4 password encryption, TLS, Arrow IPC output, and PEP 249 cursors."
status: stable
state: planned
has_chapters: false
planning_quality: standard
planning_degraded_reason: null
plan_revision: 4
plan_commit: a75234db
state_revision: 1
current_task: "t01"
last_verified_checkpoint: null
last_reviewed_commit: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-08T02:15:00Z"
generated: { by: flow/0.36.0, at: "2026-12-06T03:45:00Z" }
verified: []
tags:
  - feature
  - database
  - drivers
  - pyo3
  - sybase
  - tds5
sources:
  - id: research-dossier
    resource: .agents/bundles/specs/native-driver-sybase/research/native-drivers-for-remaining-engines_20261205.md
    title: "Feasibility dossier for pure-Rust companion driver wheels"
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
    title: "Existing rsa and sha1 dependency pins"
  - id: db-lib
    resource: src/rs/vertebra-db/src/lib.rs
    title: "Feature-gated vertebra-db modules and install_rustls_provider"
  - id: core-tls
    resource: src/rs/vertebra-core/src/tls.rs::TlsProfile
    title: "TlsProfile crypto provider and protocol versions"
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
  - id: packaging-test
    resource: src/py/tests/unit/build/packaging/test_extension_wheels.py
    title: "Post-cleanup packaging test split establishing unit/build/packaging/test_extension_wheels.py"
  - id: conformance
    resource: src/py/tests/integration/db/test_driver_conformance.py::EngineConformanceSpec
    title: "Cross-driver SQL conformance specification registry"
  - id: conftest
    resource: src/py/tests/conftest.py
    title: "Pytest database container fixture plugin list"
  - id: pytest-databases-sybase
    resource: https://github.com/litestar-org/pytest-databases/blob/main/pytest_databases/docker/sybase.py
    title: "Sybase container service (datagrip/sybase:16.0, port 5000)"
  - id: go-dblib-login
    resource: https://github.com/SAP/go-dblib/blob/main/tds/loginConfig.go
    title: "Apache-2.0 TDS 5.0 login record field order and widths"
  - id: go-dblib-auth
    resource: https://github.com/SAP/go-dblib/blob/main/tds/login.go
    title: "Apache-2.0 ENCRYPT4 negotiation and LOGPWD3, REMPWD3, SYMKEY replies"
  - id: go-dblib-crypto
    resource: https://github.com/SAP/go-dblib/blob/main/tds/crypto.go
    title: "Apache-2.0 RSA-OAEP-SHA1 and symmetric key generation"
  - id: release-workflow
    resource: .github/workflows/release.yaml
    title: "Per-package PyPI OIDC Trusted Publisher matrix"
  - id: pypi-warehouse-github-oidc
    resource: https://github.com/pypi/warehouse/blob/main/warehouse/oidc/models/github.py
    title: "PendingGitHubPublisher uniqueness constraint across owner, repo, workflow, and environment"
---

# Native Sybase Driver Wheel

<!-- truth: start -->
- Users install `vertebra-core[sybase]` to connect to Sybase over pure-Rust TDS 5.0 without FreeTDS or ODBC libraries [^research-dossier] [^adr-004].
- `vertebra-sybase` builds `vertebra._sybase` with `gil_used = false`, pins `vertebra-core==<current>` (root `[tool.bumpversion].current_version`, `0.11.0` at HEAD), and ships only `vertebra/_sybase.pyi` [^adr-004] [^mssql-pyproject].
- The client dials `tokio::net::TcpStream` and `tokio_rustls` with `vertebra_core::tls::TlsProfile` (`aws_lc_rs`); it omits `vertebra-db/transport`, so no `vertebra_db::connection` symbol and no normal `ring` edge exists [^db-lib] [^core-tls].
- The TDS 5.0 login record is 568 bytes, laid out field by field from go-dblib and cross-checked by a golden capture [^go-dblib-login].
- Password encryption supports ENCRYPT4 only: RSA-OAEP-SHA1, empty label, `nonce || password`, PKCS#1 keys, `LOGPWD3`, `REMPWD3` (empty server name), and `SYMKEY` replies in that order, cipher suite `1` [^go-dblib-auth] [^go-dblib-crypto].
- Golden byte fixtures captured from `datagrip/sybase:16.0` back the login, token, codec, and loopback tests [^pytest-databases-sybase].
- Dialect tag `SYBASE_DIALECT_TAG = 16` registers `sybase` and `sybases` on default port `5000` [^driver-common] [^registry].
- Session bootstrap sends `SET CHAINED OFF; SET QUOTED_IDENTIFIER ON; SET ANSINULL ON; SET TEXTSIZE 2147483647;`, so DDL never hits Sybase error 2762.
- Cursors and single-call methods share `SybaseClient::execute_statement` [^adr-006].
- Zero-row Arrow results keep their explicit schema through `vertebra.ShmCapsule` (`/vtb-sy-<pid>-<seq>`) [^adr-004].
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Scope

Python applications gain an optional wheel, `vertebra-sybase`, for Sybase Adaptive Server over TDS 5.0 [^research-dossier]. It supports Python `3.12` through `3.15`, including free-threaded `3.14t` and `3.15t` [^adr-004]. The chapter runs after `ch03-db2` closes, because every companion wheel edits the same shared files.

The chapter delivers:

- A clean-room Rust crate under `src/rs/vertebra-sybase/` compiled to `vertebra._sybase`.
- Golden TDS byte fixtures captured from the real container by `tools/scripts/capture_sybase_fixtures.py`.
- A fail-loud stub at `src/py/vertebra/_sybase.pyi`.
- A Python adapter package under `src/py/vertebra/db/adapters/sybase/`.
- An offline Tokio loopback test target and live `pytest_databases.docker.sybase` conformance wiring [^conftest] [^conformance].

### 1.2 Code Analysis & Seam Summary

Seams are verified at commit `a75234db` against the post-`release-debt-cleanup` target layout. Protocol constants come from Apache-2.0 `SAP/go-dblib` source; the golden capture confirms them against a live server.

| Area | Files Examined | Seam |
| --- | --- | --- |
| Companion layout | `src/rs/vertebra-mssql/Cargo.toml`, `src/rs/vertebra-mssql/pyproject.toml` | Crate layout, `[lints] workspace = true`, and maturin isolation [^mssql-crate] [^mssql-pyproject] |
| TLS without `transport` | `src/rs/vertebra-db/src/lib.rs`, `src/rs/vertebra-core/src/tls.rs` | `connection.rs` compiles only with `transport`; `install_rustls_provider` needs only `rustls-provider` [^db-lib] [^core-tls] |
| PyO3 cursor and async | `src/rs/vertebra-db/src/py_cursor.rs`, `src/rs/vertebra-db/src/py_async.rs` | Hoisted `BufferedCursorState`, `lock_state`, `BufferedExecutingGuard`, `py_bytes`, `run_sync_with_completion_queue`, and `LeaseSlot` [^db-py-cursor] |
| RSA | `src/rs/vertebra-mysql/Cargo.toml` | `rsa` `0.9` and `sha1` `0.10` already in the lockfile [^mysql-crate] |
| Registry | `_common.py`, `registry.py` | Dialect tag table and scheme map [^driver-common] [^registry] |
| Packaging | `build_ci_wheels.py`, `verify_wheels.py`, `test_extension_wheels.py` | Table-driven archive verifier and exact exclude-list equality [^wheel-builder] [^packaging-test] |
| Container | `pytest_databases.docker.sybase` | `datagrip/sybase:16.0`, port `5000`, startup timeout `300` [^pytest-databases-sybase] |

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **REQ-01 (Wheel Isolation):** `src/rs/vertebra-sybase/pyproject.toml` pins `vertebra-core==<current>`, ships only `vertebra/_sybase.pyi`, and excludes `.py`, `.so`, `py.typed`, `_vertebra.pyi`, and the 15 sibling stubs. All 15 sibling manifests exclude `**/py/vertebra/_sybase.pyi` [^adr-004] [^packaging-test].
- **REQ-02 (Free-Threaded Safety):** `#[pymodule(gil_used = false)]` releases the GIL around network and codec work, declares every `#[pyclass]` with `frozen, immutable_type`, and uses `_vertebra_sybase_completion_drainer` [^adr-004].
- **REQ-03 (Canonical Exceptions and Capsules):** `_sybase` resolves exceptions and `ArrowCursor` from `vertebra._vertebra` and hands Arrow buffers to `vertebra.ShmCapsule` [^adr-004].
- **REQ-04 (Registry):** `SybaseConfig` uses `SYBASE_DIALECT_TAG = 16`, schemes `sybase` and `sybases`, port `5000`, `from_url()`, and `pool_key()`, and joins `REGISTERED_CONFIG_TYPES` [^driver-common] [^registry].
- **REQ-05 (Stubs and Metadata):** `_sybase.pyi` and the crate README pass `mypy.stubtest`, `check_extras.py`, `check_package_metadata.py`, and `make sybase-wheel-check` [^wheel-builder].
- **REQ-06 (TLS Provider):** TLS uses `rustls` with `aws_lc_rs` through `TlsProfile`; `cargo tree -e normal -i ring` prints no `ring v` line [^db-lib].
- **REQ-40 (Framing, Login, Encryption):** 8-byte big-endian packet framing, the 568-byte TDS 5.0 login record, the `TDS_CAPABILITY` token, direct TLS 1.2 or 1.3 (`Strict` supported), and ENCRYPT4 password encryption [^go-dblib-login] [^go-dblib-auth].
- **REQ-41 (Bootstrap and Transactions):** Autocommit through the bootstrap batch after login; explicit transactions through `BEGIN TRANSACTION`.
- **REQ-42 (Batches, Dynamic SQL, Tokens):** `TDS_LANGUAGE` and `TDS_DYNAMIC`/`TDS_DYNAMIC2` requests; decoding of `ROWFMT`, `ROWFMT2`, `ROW`, `PARAMFMT`, `PARAMS`, `DONE`, `DONEPROC`, `DONEINPROC`, `EED`, `MSG`, `ENVCHANGE`, `RETURNSTATUS`, `LOGINACK`, and `CAPABILITY`.
- **REQ-43 (Sybase Type Codecs and Zero-Row Schema):** Integer, unsigned, `bit`, float, exact `numeric`/`decimal`, `money`, character, `unichar`, `univarchar`, `text`, `unitext`, `image`, binary, `date`, `time`, `datetime`, `smalldatetime`, `bigdatetime`, and `bigtime`; zero-row results keep their Arrow schema.
- **REQ-44 (Cancel, Leases, Helper, Cursors):** `SyncSybaseDriver`, `AsyncSybaseDriver`, both cursors, and single-call methods on one runner; out-of-band `ATTENTION` cancel; connection-scoped leases (`DIALECT_TAG_SYBASE = 16`); `connect_database(database)` [^adr-006].
- **REQ-45 (Golden, Loopback, Container Verification):** Golden fixtures from the real container, an offline loopback target, and `pytest_databases.docker.sybase` conformance with one amd64 `make db-conformance ENGINE=sybase` run at `/flow:finish` [^pytest-databases-sybase] [^conformance].

### 2.2 Module & Symbol Contracts

Rust modules under `src/rs/vertebra-sybase/src/`:

| Module | Owns |
| --- | --- |
| `errors.rs` | `SybaseErrorKind`, `SybaseError`, `sybase_error_to_py`, `is_fatal_severity` |
| `config.rs` | `SybaseClientConfig`, `SybaseTlsMode`, `SybasePasswordEncryption`, `SybaseIsolationLevel` |
| `tls.rs` | `build_rustls_client_config`, `server_name` |
| `tds/packet.rs` | `PacketType`, `PacketHeader`, `write_tds_message`, `TdsPacketStream`, `encode_attention_packet` |
| `tds/login.rs` | `TDS_LOGIN_RECORD_LEN = 568`, `encode_login_packet`, `encode_capability_token` |
| `tds/rowfmt.rs` | `decode_rowfmt`, `decode_rowfmt2`, `decode_paramfmt`, `decode_row` |
| `tds/tokens.rs` | `TdsToken`, `DoneStatus`, `EedToken`, `EnvChange`, `TokenStreamReader` |
| `tds/requests.rs` | `encode_language_request`, `encode_param_block`, `encode_dynamic_prepare`, `encode_dynamic_exec`, `encode_dynamic_dealloc` |
| `tds/auth.rs` | `Encrypt4Challenge`, `check_negotiation_msg`, `parse_encrypt4_params`, `rsa_encrypt`, `encode_encrypt4_reply` |
| `codecs/{mod,numeric,text,temporal}.rs` | `SybaseTypeId`, `SybaseColumnMeta`, `SybaseDecimal`, `SybaseCellValue`, `SybaseQueryResult`, `decode_column_value`, `cell_to_py` |
| `params.rs`, `py_params.rs` | `SybaseParam`, `rewrite_sybase_sql`, `rewrite_sybase_placeholders`, `prepare_sql_and_params` |
| `transport.rs` | `SybaseStream`, `dial`, `SybaseCancelState`, `SybaseCancelHandle` |
| `session.rs`, `exec.rs` | `SybaseSession`, `SESSION_BOOTSTRAP_SQL`, language/dynamic execution and streaming (`execute_language_streaming`, `execute_dynamic_streaming`), transactions, `ATTENTION` |
| `arrow_export.rs` | `SYBASE_SHM_PREFIX`, `build_arrow_schema`, `rows_to_record_batch`, `open_sybase_shm_writer`, `SybaseArrowStreamExporter` (`ShmArrowStreamWriter`) |
| `stmt_cache.rs`, `client.rs` | `PreparedStmtCache`, `SybaseClient::execute_statement`, `SybaseClient::execute_dynamic_streaming` |
| `broker.rs` | `DIALECT_TAG_SYBASE`, `SybaseBrokerBackend` |
| `runtime.rs`, `cursor_common.rs`, `cursor_sync.rs`, `cursor_async.rs` | Drainer constant, re-exported `vertebra-db` completion/lease/cursor helpers, `SybaseCursorCore`, `SyncSybaseCursor`, `AsyncSybaseCursor` |
| `py_sync.rs`, `py_async.rs`, `lib.rs` | `SyncSybaseClient`, `AsyncSybaseClient`, `#[pymodule(gil_used = false)] _sybase` |

Python modules under `src/py/vertebra/db/adapters/sybase/`: `config.py` (`SybaseConfig`), `core.py` (`SybaseCore`), `_base.py` (`_SybaseDriverBase`), `_sync.py` (`SyncSybaseDriver`), `_async.py` (`AsyncSybaseDriver`), `driver.py`, and `__init__.py`.

ENCRYPT4 exchange [^go-dblib-auth] [^go-dblib-crypto]:

1. The client sends the login record with an empty `lpw` and `lseclogin = 0xA1`, followed by the capability token.
2. The server answers `LOGINACK` status `7`, `TDS_MSG` id `35`, `PARAMFMT`/`PARAMS` with cipher suite (`INT4`, must be `1`), PKCS#1 public key, and nonce.
3. The client sends `TDS_MSG` id `31` (`LOGPWD3`) with the RSA-OAEP-SHA1 encryption of `nonce || password`, then `TDS_MSG` id `32` (`REMPWD3`) with one entry (empty `VARCHAR` server name plus `LONGBINARY` encryption of `nonce || password`), then `TDS_MSG` id `34` (`SYMKEY`) with the encryption of `nonce || 32-byte session key`.
4. The server answers `LOGINACK` status `5`, `CAPABILITY`, and the final `DONE`.

go-dblib sends the `REMPWD3` entry on every ENCRYPT4 login as the current-server credential. ENCRYPT, ENCRYPT2, ENCRYPT3, and any cipher suite other than `1` fail with `OperationalError`. Where go-dblib details were not confirmed against a server (session key generation and wrapping), the golden capture verifies them.

### 2.3 Non-Goals / Out-of-Scope

- Copying LGPL TDS 5.0 source code.
- Reusing `tiberius`, which targets SQL Server TDS `7.x` [^research-dossier].
- ENCRYPT, ENCRYPT2, and ENCRYPT3 password encryption and remote-server password lists.
- Bulk copy (`bcp`) and textptr `WRITETEXT` updates.
- SQLSpec, ADK, Litestar, and events store integrations (follow-up spec).
- A new pytest-databases extension; the existing `pytest_databases.docker.sybase` fixture is used.

### 2.4 Failure Modes / Invariants

- **Sybase error 2762:** The bootstrap sends `SET CHAINED OFF` before user SQL; explicit transactions begin only on `BEGIN TRANSACTION`.
- **Decimal sign:** Sybase stores `0` for positive and `1` for negative with a big-endian magnitude; precision outside `1..=38` or scale above precision is `DataError`.
- **Password downgrade:** `password_encryption = "required"` fails with `OperationalError` when the server skips negotiation; `auto` retries once in plaintext only after `TDS_LOG_FAIL` without negotiation.
- **Strict TLS:** `sybases://` defaults to `verify-full`; `tls_profile = "strict"` with `disable` or `prefer` fails with `InterfaceError` from the local check.
- **Zero-row schema loss:** Empty results build `RecordBatch::new_empty(schema)` and still write a valid `VTBARROW` stream.
- **Leaks:** Dropping `ArrowCursor` or cancelling a task runs producer cleanup and drops `LeaseGuard`.
- **Attention desync:** After `ATTENTION`, the session drains until `DONE` carries `ATTN` (`0x0020`); a drain timeout marks it broken.
- **Crypto provider:** `cargo tree -p vertebra-sybase -e normal -i ring` prints no `ring v` line.

### 2.5 Open Decisions

| Topic | Options |
| --- | --- |
| Sybase CI container policy | `(Recommended)` Run `datagrip/sybase:16.0` (`300` s startup) in the full CI lane only. Alternative: every pull request. |
| Default `password_encryption` | `(Recommended)` `auto`, so servers requiring encryption negotiate ENCRYPT4 and plain containers still connect. Alternative: `required`. |

### Shared Wiring & PyPI First-Release Bootstrap

Independent standalone spec (`SYBASE_DIALECT_TAG = 16`). Recommended sequencing after `native-driver-databricks` (`13`), `native-driver-mongodb` (`14`), and `native-driver-db2` (`15`) so shared manifests and registries update once per wheel.

Shared repository surfaces touched when landing `vertebra-sybase` (with sibling companion `src/rs/vertebra-*/pyproject.toml` files adding the stub exclusion in alphabetical order):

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

**PyPI OIDC bootstrap:** `vertebra-sybase` was available on PyPI (HTTP 404 on 2026-12-05). PyPI enforces `_pending_github_oidc_publisher_uc` on `(repository_name, repository_owner, workflow_filename, environment)` without the project name, so at most one Pending Publisher can share `(cofin, vertebra, release.yaml, pypi)` at a time [^pypi-warehouse-github-oidc]. Ship one new driver per release via a Pending Publisher (converted to a permanent Trusted Publisher on first publish), or bootstrap multiple new wheels in one release with a one-time API-token `uv publish` / `twine upload`, revoke the token, and attach the permanent Trusted Publisher on PyPI.

## 3. Documentation & OKF Knowledge Plan

- `t46` adds `vertebra._sybase` to `docs/reference/native-stubs/index.md` and `data.md`, updates `AGENTS.md`, and routes Sybase paths in `areas.toml`.
- `t02` adds `src/rs/vertebra-sybase/README.md`; `t04` adds the fixture README with regeneration steps.
- Spec closeout refreshes `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` with the ENCRYPT4 and golden-fixture findings.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Owning Tasks | Strategy | Canonical Check |
| --- | --- | --- | --- |
| REQ-01 | `t01`, `t02`, `t03`, `t33`, `t41` | `static_validation` | `test_extension_wheels.py`, `test_optional_driver_wheels.py`, `make sybase-wheel-check` |
| REQ-02 | `t26`–`t31`, `t45` | `behavior_tdd` | `GIL_USED is False`, `test_freethreaded_gil.py` |
| REQ-03 | `t05`, `t22`, `t29`, `t30` | `behavior_tdd` | Exception identity and `ShmCapsule` tests |
| REQ-04 | `t06`, `t37`, `t43` | `behavior_tdd` | `adapters/sybase/test_config.py`, `DatabaseRegistry.parse_url` |
| REQ-05 | `t02`, `t03`, `t32`, `t38`, `t41`, `t46` | `static_validation` | `mypy.stubtest vertebra._sybase`, `check_extras.py`, `check_package_metadata.py` |
| REQ-06 | `t01`, `t07`, `t19` | `static_validation` | `cargo tree -e normal -i ring` has no `ring v` line |
| REQ-40 | `t04`, `t08`, `t14`, `t18`, `t19`, `t20`, `t35` | `behavior_tdd` | `tds::login::`, `tds::auth::`, `session::`, `loopback_wire` |
| REQ-41 | `t20`, `t21`, `t36`, `t39`, `t40` | `behavior_tdd` | Bootstrap and 2762 loopback tests |
| REQ-42 | `t12`, `t13`, `t15`, `t16`, `t17`, `t21`, `t24` | `behavior_tdd` | `tds::rowfmt::`, `tds::tokens::`, `tds::requests::` |
| REQ-43 | `t09`, `t10`, `t11`, `t15`, `t22`, `t36` | `behavior_tdd` | `codecs::`, golden SELECT decode, zero-row Arrow test |
| REQ-44 | `t19`, `t21`, `t23`–`t30`, `t38`–`t40` | `behavior_tdd` | `client::`, `broker::`, cursor tests, `adapters/sybase/test_driver.py` |
| REQ-45 | `t04`, `t34`–`t36`, `t44`, `t45` | `integration_acceptance` | Golden fixtures, `loopback_wire`, `test_sybase_native.py`, amd64 `make db-conformance ENGINE=sybase` |

## 5. Implementation Plan

`t01` registers the workspace member so every Rust task runs its own `cargo test --lib <module>::`; each Rust task adds its own `mod` line to `lib.rs`. `t03` declares the `sybase` extra before `t38` names it in Python. `t33` changes all sibling exclude lists and both isolation tests together. Shared files re-anchor on symbols because `ch01`–`ch03` edit them first (15 sibling stubs, tag `16`).

Ready in parallel after `t01`: `t02`, `t04`, `t05`. Rust chain: the `src/lib.rs` writers (`t05` -> `t06` -> `t07` -> `t08` -> `t09` -> `t12` -> `t13` -> `t19` -> ... -> `t31`) run one task at a time because each task adds its own `mod` line; `t08` also waits for `t04`. The `codecs/mod.rs` writers (`t09` -> `t10` -> `t11`) and the `tds/mod.rs` writers (`t08` -> `t14` -> `t15` -> `t16` -> `t17` -> `t18`) chain the same way and interleave with the `lib.rs` chain where their files differ. After `t03`: `t37`. After `t34`: `t35` -> `t36`, because both add a `mod` line to `tests/loopback_wire/main.rs`.

### Scaffold, Packaging, and Golden Fixtures

- [ ] `t01` — Scaffold vertebra-sybase crate manifest, build script, and workspace member (`tasks/t01-crate-manifest-and-build-scaffold.md`)
- [ ] `t02` — Author vertebra-sybase wheel manifest and PyPI README (`tasks/t02-wheel-manifest-and-readme.md`)
- [ ] `t03` — Wire the sybase extra into root pyproject.toml and uv.lock (`tasks/t03-wire-root-pyproject-extra.md`)
- [ ] `t04` — Capture golden Sybase wire fixtures from the real container (`tasks/t04-capture-golden-wire-fixtures.md`)

### Core Types, Config, and Codecs

- [ ] `t05` — Implement SybaseError classification and PyO3 exception mapping (`tasks/t05-sybase-errors-and-mapping.md`)
- [ ] `t06` — Implement SybaseClientConfig and sybase/sybases DSN parser (`tasks/t06-sybase-rust-config.md`)
- [ ] `t07` — Build the rustls client config from TlsProfile (`tasks/t07-sybase-tls-client-config.md`)
- [ ] `t08` — Implement clean-room TDS 5.0 packet framing (`tasks/t08-tds5-packet-framing.md`)
- [ ] `t09` — Implement Sybase numeric, integer, bit, float, decimal, and money codecs (`tasks/t09-sybase-numeric-codecs.md`)
- [ ] `t10` — Implement Sybase character, unicode, LOB, and binary codecs (`tasks/t10-sybase-text-and-binary-codecs.md`)
- [ ] `t11` — Implement temporal codecs, value dispatch, and cell_to_py (`tasks/t11-sybase-temporal-codecs-and-dispatch.md`)
- [ ] `t12` — Implement the Sybase placeholder rewriter and SybaseParam (`tasks/t12-placeholder-rewriter.md`)
- [ ] `t13` — Convert Python parameters into SybaseParam values (`tasks/t13-python-parameter-conversion.md`)

### TDS 5.0 Protocol

- [ ] `t14` — Encode the TDS 5.0 login record and capability token (`tasks/t14-tds5-login-record-and-capability.md`)
- [ ] `t15` — Decode ROWFMT, ROWFMT2, ROW, PARAMFMT, and PARAMS tokens (`tasks/t15-tds5-row-and-param-formats.md`)
- [ ] `t16` — Decode control tokens and dispatch the token stream (`tasks/t16-tds5-control-tokens-and-reader.md`)
- [ ] `t17` — Encode language, dynamic, and parameter requests (`tasks/t17-tds5-request-encoders.md`)
- [ ] `t18` — Implement ENCRYPT4 RSA password encryption (`tasks/t18-encrypt4-password-auth.md`)

### Session, Client, and Broker

- [ ] `t19` — Implement the TCP/TLS stream and SybaseCancelHandle (`tasks/t19-transport-stream-and-cancel-handle.md`)
- [ ] `t20` — Connect a SybaseSession with ENCRYPT4 login and autocommit bootstrap (`tasks/t20-session-connect-and-bootstrap.md`)
- [ ] `t21` — Execute batches, dynamic statements, transactions, and ATTENTION cancel (`tasks/t21-session-execution-and-attention.md`)
- [ ] `t22` — Implement the VTBARROW Arrow exporter with zero-row schemas (`tasks/t22-arrow-shm-exporter.md`)
- [ ] `t23` — Implement the bounded prepared statement cache (`tasks/t23-prepared-statement-cache.md`)
- [ ] `t24` — Implement SybaseClient with the shared statement runner (`tasks/t24-sybase-client-runner.md`)
- [ ] `t25` — Implement SybaseBrokerBackend with DIALECT_TAG_SYBASE = 16 (`tasks/t25-sybase-broker-backend.md`)

### PyO3 Surface and Stub

- [ ] `t26` — Implement cursor helpers and the sync completion runtime (`tasks/t26-cursor-shared-helpers.md`)
- [ ] `t27` — Implement the PyO3 SyncSybaseCursor (`tasks/t27-pyo3-sync-cursor.md`)
- [ ] `t28` — Implement the PyO3 AsyncSybaseCursor (`tasks/t28-pyo3-async-cursor.md`)
- [ ] `t29` — Implement the PyO3 SyncSybaseClient (`tasks/t29-pyo3-sync-client.md`)
- [ ] `t30` — Implement the PyO3 AsyncSybaseClient (`tasks/t30-pyo3-async-client.md`)
- [ ] `t31` — Assemble the vertebra._sybase module (gil_used = false) (`tasks/t31-pymodule-exports.md`)
- [ ] `t32` — Author the fail-loud vertebra/_sybase.pyi stub (`tasks/t32-pyi-stub.md`)
- [ ] `t33` — Exclude _sybase.pyi from all sibling wheels and update isolation tests (`tasks/t33-exclude-stub-from-sibling-wheels.md`)

### Loopback Tests

- [ ] `t34` — Build the offline loopback TDS 5.0 server harness (`tasks/t34-loopback-server-harness.md`)
- [ ] `t35` — Add loopback login, ENCRYPT4, and TLS scenarios (`tasks/t35-loopback-auth-and-tls-scenarios.md`)
- [ ] `t36` — Add loopback query, dynamic SQL, Arrow, and cancel scenarios (`tasks/t36-loopback-query-and-cancel-scenarios.md`)

### Python Adapter

- [ ] `t37` — Register SYBASE_DIALECT_TAG and implement SybaseConfig (`tasks/t37-python-dialect-tag-and-config.md`)
- [ ] `t38` — Implement SybaseCore, _SybaseDriverBase, and core unit tests (`tasks/t38-python-core.md`)
- [ ] `t39` — Implement SyncSybaseDriver and sync unit tests (`tasks/t39-python-sync-driver.md`)
- [ ] `t40` — Implement AsyncSybaseDriver, package exports, and async unit tests (`tasks/t40-python-async-driver-and-exports.md`)

### Shared-File Wiring

- [ ] `t41` — Wire verify_wheels.py, Makefile, CI, and release workflows (`tasks/t41-wire-wheel-builder-and-makefile.md`)
- [ ] `t43` — Wire SybaseConfig into registry.py and the dialect tag contract test (`tasks/t43-wire-registry-and-dialect-contract.md`)
- [ ] `t44` — Wire the Sybase container fixture, ConformanceGate, and native tests (`tasks/t44-wire-container-fixture-and-native-tests.md`)
- [ ] `t45` — Wire free-threaded GIL checks and the Sybase conformance spec (`tasks/t45-wire-gil-and-conformance-specs.md`)
- [ ] `t46` — Update areas.toml, native stub docs, and AGENTS.md (`tasks/t46-wire-areas-docs-and-agents.md`)

### Fast Chapter Gate (< 60s)

Run once per `/flow:implement` batch. Each command applies once its target exists: `--test loopback_wire` after `t34`, stubtest after `t32`, and the pytest directory after `t37`.

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib --test loopback_wire --quiet
! cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-sybase -e normal -i ring 2>/dev/null | grep -q '^ring v'
uv run --no-sync python -m mypy.stubtest vertebra._sybase
uv run --no-sync pytest src/py/tests/unit/db/adapters/sybase/ -q
```

The `cargo tree` gate passes when no `ring v` line appears (`cargo tree -i` exits non-zero when `ring` is absent, so the gate inverts `grep`). `make lint-all`, `make sybase-wheel-check`, and one `make db-conformance ENGINE=sybase` run on amd64 belong to `/flow:finish`.

## 6. Current State & Remaining Plan Snapshot

- **Spec state:** `planned` (`status: stable`, `plan_revision: 4`, `plan_commit: a75234db`).
- **Completed tasks:** `0` of `45`.
- **Current task:** `t01` (recommended after `native-driver-db2`).
- **Last reviewed commit:** none for this revision.

[^research-dossier]: `.agents/bundles/specs/native-driver-sybase/research/native-drivers-for-remaining-engines_20261205.md` — Feasibility dossier for pure-Rust companion driver wheels.
: `.agents/bundles/specs/native-driver-sybase/spec.md` — Root multi-chapter specification and shared wiring contract.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Companion wheel boundaries and `ShmCapsule` ownership.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native PEP 249 cursors and connection-scoped leases.
[^mssql-crate]: `src/rs/vertebra-mssql/Cargo.toml` — Reference wire-protocol companion crate manifest.
[^mssql-pyproject]: `src/rs/vertebra-mssql/pyproject.toml` — Reference maturin include and exclude patterns.
[^mysql-crate]: `src/rs/vertebra-mysql/Cargo.toml` — Existing `rsa` `0.9` and `sha1` `0.10` pins.
[^db-lib]: `src/rs/vertebra-db/src/lib.rs` — Feature-gated modules; `connection` requires `transport`.
[^core-tls]: `src/rs/vertebra-core/src/tls.rs::TlsProfile` — `aws-lc-rs` provider and protocol versions per profile.
[^db-py-cursor]: `src/rs/vertebra-db/src/py_cursor.rs` — Shared `BufferedCursorState` and `PlanLruCache`.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig` — Dialect tags and base config contract.
[^registry]: `src/py/vertebra/db/registry.py::REGISTERED_CONFIG_TYPES` — Configuration tuple feeding URL scheme dispatch.
[^wheel-builder]: `tools/scripts/build_ci_wheels.py` — CI wheel packaging and standalone archive verifier.
[^packaging-test]: `src/py/tests/unit/build/packaging/test_extension_wheels.py` — Post-cleanup packaging test split establishing `unit/build/packaging/test_extension_wheels.py`.
[^conformance]: `src/py/tests/integration/db/test_driver_conformance.py::EngineConformanceSpec` — Cross-driver SQL conformance registry.
[^conftest]: `src/py/tests/conftest.py` — Pytest database container plugin list.
[^pytest-databases-sybase]: `https://github.com/litestar-org/pytest-databases/blob/main/pytest_databases/docker/sybase.py` — Sybase container service on port `5000` with a `300` s startup timeout.
[^go-dblib-login]: https://github.com/SAP/go-dblib/blob/main/tds/loginConfig.go — Apache-2.0 login record `pack()` field order and widths.
[^go-dblib-auth]: https://github.com/SAP/go-dblib/blob/main/tds/login.go — Apache-2.0 ENCRYPT4 negotiation and reply messages.
[^go-dblib-crypto]: https://github.com/SAP/go-dblib/blob/main/tds/crypto.go — Apache-2.0 RSA-OAEP-SHA1 encryption and session key generation.
[^release-workflow]: `.github/workflows/release.yaml` — Per-package `upload_pypi` matrix using OIDC Trusted Publishers.
[^pypi-warehouse-github-oidc]: https://github.com/pypi/warehouse/blob/main/warehouse/oidc/models/github.py — `PendingGitHubPublisher` unique constraint `_pending_github_oidc_publisher_uc`.
