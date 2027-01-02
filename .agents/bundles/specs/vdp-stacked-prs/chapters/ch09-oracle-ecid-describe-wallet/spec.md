---
type: Spec
flow_id: vdp-stacked-prs
parent_flow: vdp-stacked-prs
chapter_id: ch09-oracle-ecid-describe-wallet
title: "Oracle ECID Forwarding, Parse-Only Describe, Proxy User, Timezone & Wallet TLS"
description: "Forward Oracle ECID end-to-end with pool reset, add DDL-safe parse-only Describe, wire proxy_user, configurable session_timezone, in-memory wallet material, strict TLS probing, and LONG/CLOB dictionary view tests."
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters:
  - ch01-optional-pyo3-and-upgrades
replan_trigger: null
plan_revision: 2
plan_commit: "9e85026a8"
current_task: null
last_verified_checkpoint: "9ffab3f05"
last_reviewed_commit: 9ffab3f05
generated:
  by: "flow/0.30.1"
  at: "2027-01-01T22:30:00Z"
verified:
  - by: "agent:code-reviewer"
    at: "2027-01-02T03:42:00Z"
    commit: "9ffab3f05"
  - by: "agent:spec-reviewer"
    at: "2027-01-01T23:21:01Z"
    commit: "9e85026a8"
sources:
  - id: root-spec
    resource: repo:.agents/bundles/specs/vdp-stacked-prs/spec.md
    title: "Master stacked-PR roadmap and Upstream Blocker Policy"
  - id: oracle-config
    resource: repo:crates/vertebra-oracle/src/config.rs::OracleClientConfig
    title: "Validated Oracle client options and TLS profile enforcement"
  - id: oracle-dialer
    resource: repo:crates/vertebra-oracle/src/dialer.rs::dial_oracledb_inner
    title: "Oracle TNS/wallet resolution, session dialer, and hardcoded UTC ALTER SESSION"
  - id: oracle-seps
    resource: repo:crates/vertebra-oracle/src/seps.rs::discover_seps_wallet
    title: "Oracle SEPS externalauth wallet discovery and zip extraction"
  - id: oracle-session
    resource: repo:crates/vertebra-oracle/src/client/worker/session.rs::WorkerSession
    title: "WorkerCommand execution loop and session attribute flush path"
  - id: oracle-handle
    resource: repo:crates/vertebra-oracle/src/client/worker/handle.rs::OracleWorkerHandle
    title: "Worker thread handle, ECID staging, and pool attribute reset helpers"
  - id: oracle-py-client
    resource: repo:crates/vertebra-oracle/src/client/py.rs::SyncOracleClient
    title: "PyO3 sync and async Oracle client methods"
  - id: oracle-types
    resource: repo:crates/vertebra-oracle/src/types.rs::OracleColumn
    title: "Oracle column metadata descriptor and row cell decoder"
  - id: oracle-py-config
    resource: repo:python/vertebra/db/adapters/oracle/config.py::OracleConfig
    title: "Python OracleConfig, wallet resolution, and client kwargs builder"
  - id: oracle-py-driver
    resource: repo:python/vertebra/db/adapters/oracle/driver.py::SyncOracleDriver
    title: "Python sync and async Oracle drivers and connection pools"
  - id: db-temp-secret
    resource: repo:crates/vertebra-db/src/temp_secret.rs::TempSecretFile
    title: "Restricted-mode zeroize-before-unlink temporary secret file pattern"
tags:
  - oracle
  - tracing
  - describe
  - wallet
  - tls
  - drivers
---

# Oracle ECID Forwarding, Parse-Only Describe, Proxy User, Timezone & Wallet TLS

<!-- truth: start -->
- Resolves GitHub `#719` (P0) and `#732` (P2) for `vertebra-oracle` and `python/vertebra/db/adapters/oracle/`, stacked on `ch01-optional-pyo3-and-upgrades` (`oracledb` upgraded to latest release and optional `pyo3`).
- `ch09:t01` forwards `attrs.ecid` onto `oracledb::Connection` during connect and `ensure_connected_and_flush_attrs` and resets `ECID` on pool return (`reset_untagged_session_attrs` / `reset_for_new_purity`); if upgraded `oracledb` still omits `set_ecid`, ECID remains local-only diagnostic staging (cleared on pool reset) paired with an explicit Upstream Blocker Review Note in `database-driver-limitations.md`.
- `ch09:t02` adds a DDL-safe parse-only `WorkerCommand::Describe` using `stmt.ensure_fully_parsed()` and `stmt.out_metadata()`, returning typed `OracleColumn` descriptors including `char_length` without fetching rows.
- `ch09:t03` wires `proxy_user`, validated `session_timezone` (with `"inherit"` opt-out from hardcoded UTC), in-memory `.zip`/PEM wallet material (including `cwallet.sso` extraction inside `seps.rs::discover_seps_wallet` for `auth_mode="external"`), `tls_profile="strict"` if upgraded `oracledb` exposes custom `rustls::ClientConfig`, and `LONG`/`CLOB` dictionary view tests.
- Upstream Honesty Policy: implement every hook exposed by upgraded `oracledb`; keep local-only ECID staging (with pool reset), fail-closed `tls_profile="strict"`, or mode-`0600` zeroized ephemeral wallet dir for any hook still absent upstream and log an explicit Upstream Blocker Review Note in task notes and `database-driver-limitations.md`.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

`vertebra-oracle` already stages `ecid` in `OracleWorkerHandle` and encodes it into `last_piggyback_frame`[^oracle-handle], yet `WorkerSession::ensure_connected_and_flush_attrs`[^oracle-session] and `dial_oracledb_inner`[^oracle-dialer] never forward `ecid` onto `oracledb::Connection`, leaving `SYS_CONTEXT('USERENV', 'ECID')` unset (`#719`).

In addition, `#732` identifies five Oracle production gaps: no parse-only `describe()` command for query column metadata, no `proxy_user` authentication option, a hardcoded `ALTER SESSION SET TIME_ZONE = '+00:00'` in `dial_oracledb_inner`[^oracle-dialer], in-memory `.zip`/PEM wallet buffers never wired into `oracledb::Config`[^oracle-py-config], and missing conformance coverage for `LONG`/`CLOB` dictionary views (`ALL_VIEWS`, `USER_VIEWS`, `V$SQL_PLAN`).

### 1.2 Upstream Honesty Policy & `ch01` Dependency

`ch01-optional-pyo3-and-upgrades` upgrades `oracledb` to its latest available release and makes `pyo3` optional (`default = ["pyo3"]`) on `crates/vertebra-oracle`[^root-spec]. Every task in `ch09` compiles and passes under both pure Rust (`--no-default-features`) and default PyO3 builds.

Before coding each hook (`Connection::set_ecid`, native in-memory PEM/wallet API, or custom `rustls::ClientConfig` for `tls_profile="strict"`), inspect the upgraded `oracledb` crate API:

1. If upgraded `oracledb` exposes the hook, implement it directly and verify it end-to-end.
2. If upgraded `oracledb` still omits `set_ecid`, wire ECID propagation stays documented as **local-only diagnostic staging** (clearing local staging on pool reset via `reset_untagged_session_attrs` and `reset_for_new_purity`) paired with an explicit **Upstream Blocker Review Note** in the task worksheet and [`.agents/bundles/knowledge/domains/data/database-driver-limitations.md`](../../../../knowledge/domains/data/database-driver-limitations.md) rather than silently claiming wire propagation.
3. If upgraded `oracledb` omits custom `rustls::ClientConfig`, preserve fail-closed `tls_profile="strict"` rejection and record an explicit **Upstream Blocker Review Note** in the task worksheet and [`.agents/bundles/knowledge/domains/data/database-driver-limitations.md`](../../../../knowledge/domains/data/database-driver-limitations.md).
4. If upgraded `oracledb` still requires a filesystem directory for `set_wallet_location`, extract in-memory `.zip`/PEM wallet bytes into a zeroized `0o700` directory with `0o600` files modeled on `TempSecretFile`[^db-temp-secret], clean it up on `Drop`, and record the Upstream Blocker Review Note.

### 1.3 Scoped Codebase Findings

| Surface | Existing Behavior (`path::Symbol`) | Gap Closed in `ch09` |
| --- | --- | --- |
| ECID flush | `crates/vertebra-oracle/src/client/worker/session.rs::WorkerSession::ensure_connected_and_flush_attrs`[^oracle-session] and `crates/vertebra-oracle/src/dialer.rs::dial_oracledb_inner`[^oracle-dialer] forward `client_identifier`, `module`, and `action`, skipping `ecid`. | Forward `ecid` on dial, statement flush, `reset_untagged_session_attrs`, and `reset_for_new_purity` (`ch09:t01`). |
| Describe | `OracleColumn`[^oracle-types] carries `name`, `type_code`, `type_name`, `db_size`, `precision`, `scale`, `nullable`; no `char_length` field or `WorkerCommand::Describe`. | Add `char_length: Option<usize>` on `OracleColumn`, DDL-safe `WorkerCommand::Describe`, and sync/async `describe()` (`ch09:t02`). |
| Proxy & Timezone | `OracleClientConfig`[^oracle-config] has no `proxy_user` or `session_timezone`; `dial_oracledb_inner`[^oracle-dialer] hardcodes `ALTER SESSION SET TIME_ZONE = '+00:00'`. | Add `proxy_user` (`Config::set_proxy_user`) and validated `session_timezone` with `"inherit"` opt-out (`ch09:t03`). |
| Wallet & TLS | `OracleConfig.to_client_kwargs()`[^oracle-py-config] passes `wallet_zip` bytes into `cwallet_sso_data` with `pem_cert_data=None`; `resolve_endpoint` ignores `b"PK"` zip bytes in `cwallet_sso_data`; `discover_seps_wallet`[^oracle-seps] returns raw zip bytes for `cwallet_sso_data`; `dial_oracledb_inner` forwards only `cfg.wallet_location`. | Extract zip/PEM buffers cleanly in `resolve_endpoint`, extract `cwallet.sso` from `b"PK"` `cfg.cwallet_sso_data` in `discover_seps_wallet` for `auth_mode="external"`, wire native wallet API or zeroized `0o700`/`0o600` ephemeral dir, and probe `tls_profile="strict"` (`ch09:t03`). |

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Functional Requirements (`R12`, `R13`)

- **R12 (`#719`, `ch09:t01`)**: Forward `attrs.ecid` onto `oracledb::Connection` inside `dial_oracledb_inner` and `WorkerSession::ensure_connected_and_flush_attrs`, matching `client_identifier`/`module`/`action` dirty tracking and clearing `ECID` on untagged pool return (`reset_untagged_session_attrs`) and `purity="NEW"` (`reset_for_new_purity`). Verify `SYS_CONTEXT('USERENV', 'ECID')` propagation and reset; if upgraded `oracledb` still omits `set_ecid`, keep ECID explicitly documented as local-only diagnostic staging (clearing local staging on pool reset) paired with an Upstream Blocker Review Note in `database-driver-limitations.md`.
- **R13a (`#732` part 1, `ch09:t02`)**: Add parse-only `WorkerCommand::Describe` using `oracledb` `stmt.ensure_fully_parsed()` and `stmt.out_metadata()`, guarding strictly against DDL/DML/PLSQL execution side effects before calling `ensure_fully_parsed()`, returning `Vec<OracleColumn>` / `tuple[OracleColumn, ...]` with `name`, `type_name` (`oracle_type`), `type_code`, `db_size`, `char_length`, `precision`, `scale`, and `nullable` without fetching rows.
- **R13b (`#732` part 2, `ch09:t03`)**: Add `proxy_user: Option<String>` (`oracledb::Config::set_proxy_user`), validated `session_timezone: Option<String>` (default UTC `'+00:00'`, `"inherit"` to skip `ALTER SESSION`, or validated offset/IANA region), in-memory `.zip`/PEM wallet material wiring (native API if upgraded `oracledb` supports it, else mode-`0600` zeroized ephemeral dir, plus `cwallet.sso` extraction inside `crates/vertebra-oracle/src/seps.rs::discover_seps_wallet` when `cfg.cwallet_sso_data` begins with `b"PK"` so `auth_mode="external"` works with in-memory `.zip` wallets), `tls_profile="strict"` if upgraded `oracledb` exposes custom `rustls::ClientConfig` (else fail-closed + Upstream Blocker Review Note), `LONG`/`CLOB` dictionary view conformance tests (`ALL_VIEWS`, `USER_VIEWS`, `V$SQL_PLAN`), and OKF doc updates.

### 2.2 Concrete Type & Method Contracts

#### `OracleColumn` Extension (`crates/vertebra-oracle/src/types.rs`)
- Add `#[pyo3(get)] pub char_length: Option<usize>` (default `None` in `OracleColumn::new` for backwards compatibility with existing callers).
- Populate `char_length` in `OracleColumn::from_metadata(meta, lowercase_column_names)` from upgraded `oracledb::Metadata` character-length accessor when available for character columns (`CHAR`, `VARCHAR2`, `NCHAR`, `NVARCHAR2`), else `None`.

#### Parse-Only Describe Contract (`crates/vertebra-oracle/src/client/`)
- `sql_facts::validate_describable_query_sql(sql: &str) -> Result<(), OracleError>`: strips leading SQL comments/hints (`strip_leading_sql_comments`), unwraps balanced leading `(` for parenthesized queries, and accepts only `SELECT` or `WITH` queries; rejects empty SQL, DDL (`CREATE`, `DROP`, `ALTER`, `TRUNCATE`, `GRANT`, `REVOKE`, `RENAME`, `COMMENT`, `AUDIT`, `NOAUDIT`, `FLASHBACK`, `PURGE`), DML (`INSERT`, `UPDATE`, `DELETE`, `MERGE`), and PL/SQL (`BEGIN`, `DECLARE`, `CALL`) with `OracleError::Interface` before any wire call.
- `WorkerCommand::Describe { sql: String, lowercase_column_names: bool }` -> `WorkerReply::Columns(Vec<OracleColumn>)`; `command_may_open_txn` returns `false`.
- Pure-Rust handle methods on `OracleWorkerHandle`: `describe_sync(&self, sql: &str, lowercase_column_names: bool) -> Result<Vec<OracleColumn>, OracleError>` and `describe_async(&self, sql: &str, lowercase_column_names: bool) -> Result<Vec<OracleColumn>, OracleError>`.
- PyO3 client methods (`SyncOracleClient`, `AsyncOracleClient`[^oracle-py-client]): `describe(sql: str, *, enable_lowercase_column_names: bool | None = None) -> tuple[OracleColumn, ...]` (sync) / `Awaitable[tuple[OracleColumn, ...]]` (async).
- Python driver methods (`SyncOracleDriver`, `AsyncOracleDriver`[^oracle-py-driver]): `describe(sql: str, *, enable_lowercase_column_names: bool | None = None) -> tuple[OracleColumn, ...]` supporting standalone, pooled, and pinned-transaction execution.

#### `proxy_user`, `session_timezone`, and Wallet Options (`config.rs`, `dialer.rs`, `config.py`)
- `RawOracleOptions` / `OracleClientConfig`: add `proxy_user: Option<String>` and `session_timezone: Option<String>` (both checked via `check_opt_no_nul`; empty/whitespace `proxy_user` rejected with `OracleError::Config`).
- `OracleSessionTimezone` validation helper in `config.rs`:
  - `None` -> execute `ALTER SESSION SET TIME_ZONE = '+00:00'` (preserves existing UTC default).
  - `"inherit"` (ASCII case-insensitive) -> skip `ALTER SESSION SET TIME_ZONE`.
  - Numeric offset `[+-]HH:MM` with hours in `-12:00..=+14:00` and minutes `00..=59`, `"UTC"`, or IANA region matching `^[A-Za-z][A-Za-z0-9_+-]{0,31}(/[A-Za-z0-9_+-]{1,32}){0,2}$` (max 64 bytes, zero quotes/semicolons/whitespace) -> execute `ALTER SESSION SET TIME_ZONE = '<validated>'`.
  - Any other value -> `OracleError::Config` before socket I/O.
- `OracleConfig` (`python/vertebra/db/adapters/oracle/config.py`): add `proxy_user: str | None = None`, `session_timezone: str | None = None`, and `pem_cert_data: bytes | None = None`; include `proxy_user` and `session_timezone` in `pool_key()` and `to_client_kwargs()`.
- `resolve_endpoint` (`dialer.rs`): when `cfg.wallet_location` is `None` and `cfg.cwallet_sso_data` starts with `b"PK"`, extract via `OracleWalletMaterial::from_zip_bytes` (preserving optional `pem_cert_data` override).
- `discover_seps_wallet` (`crates/vertebra-oracle/src/seps.rs`[^oracle-seps]): when `cfg.cwallet_sso_data` starts with `b"PK"`, extract `cwallet.sso` (or `ewallet.p12`) via `read_seps_bytes_from_zip` before returning SEPS bytes so `auth_mode="external"` works with in-memory `.zip` wallets (`OracleConfig(wallet_zip=...)`).

### 2.3 Non-Goals / Out-of-Scope

- No edits to `crates/vertebra-db` (ephemeral wallet directory cleanup lives inside `crates/vertebra-oracle/src/dialer.rs` so `ch09` has zero file contention with `ch10`).
- No ORDS/APEX session refactors (`ch15` consumes `ch09` ECID and describe APIs).
- No fabricating fake ECID propagation or silent TLS downgrade if upgraded `oracledb` still omits an upstream hook.

### 2.4 Failure Modes / Invariants

- **Zero DDL side effects in `describe()`**: DDL, DML, and PL/SQL statements are rejected locally before `conn.prepare()` or `stmt.ensure_fully_parsed()` runs, guaranteeing zero server mutation.
- **Zero SQL injection in `session_timezone`**: Strict allowlist validation rejects quotes, semicolons, comments, control characters, and out-of-range offsets in `OracleClientConfig::validate` before dialing.
- **Zero secret leaks from ephemeral wallets**: Any fallback wallet directory uses Unix `0o700` dir / `0o600` `create_new` files, redacts buffers in `Debug`, and overwrites all written files with zeros before unlinking on `Drop` (including error paths).
- **Pool attribute isolation**: Returning an untagged connection to a pool or checking out with `purity="NEW"` resets `ecid` alongside `client_identifier`, `module`, and `action`.
- **Honest upstream gaps**: When upgraded `oracledb` omits `set_ecid`, wire ECID propagation stays documented as local-only diagnostic staging (with pool reset clearing local staging) plus an explicit Upstream Blocker Review Note in `database-driver-limitations.md`; when upgraded `oracledb` omits custom `rustls::ClientConfig`, `tls_profile="strict"` fails closed with an explicit Upstream Blocker Review Note.

## 3. Documentation & OKF Knowledge Plan

Status: [2/2 files documented]

| Target File | Kind | Task | Summary of Update |
| --- | --- | --- | --- |
| [`.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md`](../../../../knowledge/domains/data/database-drivers-and-dialers.md) | OKF | `ch09:t03` | Document Oracle `ecid` wire forwarding, parse-only `describe()`, `proxy_user`, `session_timezone`, in-memory wallet material, and `LONG`/`CLOB` dictionary view support. |
| [`.agents/bundles/knowledge/domains/data/database-driver-limitations.md`](../../../../knowledge/domains/data/database-driver-limitations.md) | OKF | `ch09:t01`, `ch09:t03` | Update Oracle caveats and record any explicit Upstream Blocker Review Notes for hooks still absent in upgraded `oracledb`. |

## 4. Requirement-to-Task Traceability Matrix

| Req ID | Issue | Task ID | Verification Strategy |
| --- | --- | --- | --- |
| `R12` | `#719` | `ch09:t01` | Rust unit tests (`worker/tests.rs`) + Python unit tests (`test_driver_sessionless_and_context.py`) + Oracle `SYS_CONTEXT('USERENV', 'ECID')` conformance test (`test_oracle_native.py`). |
| `R13a` | `#732` | `ch09:t02` | Rust unit tests for DDL/DML/PLSQL rejection and `command_may_open_txn` + Python unit tests (`test_driver_core.py`) + live Oracle `describe()` metadata conformance test (`test_oracle_native.py`). |
| `R13b` | `#732` | `ch09:t03` | Rust unit tests for `proxy_user`, `session_timezone`, ephemeral `0o600` zeroized wallet cleanup, and `tls_profile` + Python `test_config.py` + live Oracle `LONG`/`CLOB` dictionary view tests (`test_oracle_native.py`). |

## 5. Implementation Plan

- [x] [9ffab3f] `ch09:t01` — Forward Oracle `ecid` onto `oracledb::Connection` and clear on pool return ([`tasks/t01-oracle-ecid-wire-propagation.md`](tasks/t01-oracle-ecid-wire-propagation.md))
- [x] [9ffab3f] `ch09:t02` — Add DDL-safe parse-only `Describe` `WorkerCommand` and `describe()` APIs ([`tasks/t02-oracle-describe-parse-only.md`](tasks/t02-oracle-describe-parse-only.md))
- [x] [9ffab3f] `ch09:t03` — Wire `proxy_user`, `session_timezone`, in-memory wallet, strict TLS check, `LONG`/`CLOB` tests, and OKF sync ([`tasks/t03-oracle-proxy-tz-wallet-tls-lobs.md`](tasks/t03-oracle-proxy-tz-wallet-tls-lobs.md))

### Fast Chapter Check (`< 60s`)

```bash
cargo fmt --all -- --check && cargo check -p vertebra-oracle --no-default-features && cargo test -p vertebra-oracle --lib && cargo clippy -p vertebra-oracle --all-targets -- -D warnings && uv run --no-sync pytest tests/unit/db/adapters/oracle/ -q --tb=short && uv run --no-sync ruff check python/vertebra/db/adapters/oracle/ tests/unit/db/adapters/oracle/ && make review-check
```

Reserve live Oracle container verification (`make db-conformance ENGINE=oracle`) and companion wheel isolation checks for PR closeout per [`knowledge/workflow.md`](../../../../knowledge/workflow.md).

## 6. Current State & Remaining Plan Snapshot

- **State**: `completed` (`status: stable`, `plan_revision: 2`, `plan_commit: "9e85026a8"`, `last_verified_checkpoint: "9ffab3f05"`, `last_reviewed_commit: "9ffab3f05"`).
- **Progress**: `3/3` tasks completed (`9ffab3f05`); independently audited (2/2 `APPROVE`), `vertebra-oracle` wheel rebuilt + `stubtest` passing, 100/100 Rust unit tests and 360/360 Python unit tests passing.
- **Upstream Blocker Review Notes**: Confirmed against `oracledb = "=26.0.0-beta.7"` (no `Connection::set_ecid`, no in-memory PEM setter, no custom `rustls::ClientConfig`); all three documented in `database-driver-limitations.md`.

[^root-spec]: `.agents/bundles/specs/vdp-stacked-prs/spec.md` — Master stacked-PR roadmap and Upstream Blocker Policy.
[^oracle-config]: `crates/vertebra-oracle/src/config.rs::OracleClientConfig` — Validated Oracle client options and TLS profile enforcement.
[^oracle-dialer]: `crates/vertebra-oracle/src/dialer.rs::dial_oracledb_inner` — Oracle TNS/wallet resolution, session dialer, and hardcoded UTC ALTER SESSION.
[^oracle-seps]: `crates/vertebra-oracle/src/seps.rs::discover_seps_wallet` — Oracle SEPS externalauth wallet discovery and zip extraction.
[^oracle-session]: `crates/vertebra-oracle/src/client/worker/session.rs::WorkerSession` — WorkerCommand execution loop and session attribute flush path.
[^oracle-handle]: `crates/vertebra-oracle/src/client/worker/handle.rs::OracleWorkerHandle` — Worker thread handle, ECID staging, and pool attribute reset helpers.
[^oracle-py-client]: `crates/vertebra-oracle/src/client/py.rs::SyncOracleClient` — PyO3 sync and async Oracle client methods.
[^oracle-types]: `crates/vertebra-oracle/src/types.rs::OracleColumn` — Oracle column metadata descriptor and row cell decoder.
[^oracle-py-config]: `python/vertebra/db/adapters/oracle/config.py::OracleConfig` — Python OracleConfig, wallet resolution, and client kwargs builder.
[^oracle-py-driver]: `python/vertebra/db/adapters/oracle/driver.py::SyncOracleDriver` — Python sync and async Oracle drivers and connection pools.
[^db-temp-secret]: `crates/vertebra-db/src/temp_secret.rs::TempSecretFile` — Restricted-mode zeroize-before-unlink temporary secret file pattern.
