---
type: Task
id: "ch09:t03"
chapter_id: ch09-oracle-ecid-describe-wallet
title: "Wire proxy_user, session_timezone, wallet material, strict TLS, LONG/CLOB tests & OKF"
description: "Add Oracle proxy_user and validated session_timezone options, wire in-memory zip/PEM wallet material safely, probe upgraded oracledb for strict TLS support, add LONG/CLOB dictionary view conformance tests, and synchronize OKF chapters."
status: stable
state: completed
priority: P2
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch09:t01"
  - "ch09:t02"
read_set:
  - crates/vertebra-oracle/Cargo.toml
  - crates/vertebra-oracle/src/config.rs
  - crates/vertebra-oracle/src/dialer.rs
  - crates/vertebra-oracle/src/seps.rs
  - crates/vertebra-oracle/src/pool.rs
  - crates/vertebra-oracle/src/types.rs
  - crates/vertebra-oracle/src/lib.rs
  - crates/vertebra-oracle/src/client/extract.rs
  - crates/vertebra-oracle/src/client/py.rs
  - crates/vertebra-db/src/temp_secret.rs
  - python/vertebra/db/adapters/oracle/_native.pyi
  - python/vertebra/db/adapters/oracle/config.py
  - python/vertebra/db/adapters/oracle/core.py
  - tests/unit/db/adapters/oracle/test_config.py
  - tests/integration/db/test_oracle_native.py
  - .agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
files:
  - crates/vertebra-oracle/src/config.rs
  - crates/vertebra-oracle/src/dialer.rs
  - crates/vertebra-oracle/src/seps.rs
  - crates/vertebra-oracle/src/pool.rs
  - crates/vertebra-oracle/src/types.rs
  - crates/vertebra-oracle/src/lib.rs
  - crates/vertebra-oracle/src/client/extract.rs
  - crates/vertebra-oracle/src/client/py.rs
  - python/vertebra/db/adapters/oracle/_native.pyi
  - python/vertebra/db/adapters/oracle/config.py
  - python/vertebra/db/adapters/oracle/core.py
  - .agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
tests:
  - crates/vertebra-oracle/src/config.rs
  - crates/vertebra-oracle/src/dialer.rs
  - crates/vertebra-oracle/src/seps.rs
  - tests/unit/db/adapters/oracle/test_config.py
  - tests/integration/db/test_oracle_native.py
estimated_loc: 380
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "9ffab3f05"
sources:
  - id: oracle-config
    resource: repo:crates/vertebra-oracle/src/config.rs::OracleClientConfig
    title: "OracleClientConfig option validation and strict TLS guard"
  - id: oracle-dialer
    resource: repo:crates/vertebra-oracle/src/dialer.rs::dial_oracledb_inner
    title: "Wallet extraction, oracledb::Config builder, and hardcoded UTC ALTER SESSION"
  - id: oracle-seps
    resource: repo:crates/vertebra-oracle/src/seps.rs::discover_seps_wallet
    title: "SEPS externalauth wallet discovery and zip extraction"
  - id: oracle-pool
    resource: repo:crates/vertebra-oracle/src/pool.rs::SyncOraclePool
    title: "Pool option forwarding for sync and async Oracle pools"
  - id: oracle-types
    resource: repo:crates/vertebra-oracle/src/types.rs::decode_oracledb_row
    title: "Row decoding for LONG, LONG RAW, and CLOB columns"
  - id: db-temp-secret
    resource: repo:crates/vertebra-db/src/temp_secret.rs::TempSecretFile
    title: "Reference zeroize-before-unlink mode-0600 temporary secret pattern"
  - id: oracle-py-config
    resource: repo:python/vertebra/db/adapters/oracle/config.py::OracleConfig
    title: "Python OracleConfig fields, pool_key, and to_client_kwargs"
  - id: oracle-py-core
    resource: repo:python/vertebra/db/adapters/oracle/core.py::OracleCore
    title: "OracleCore.normalize_tls_profile validation"
  - id: okf-drivers
    resource: repo:.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
    title: "OKF database drivers and dialers reference chapter"
  - id: okf-limits
    resource: repo:.agents/bundles/knowledge/domains/data/database-driver-limitations.md
    title: "OKF database driver limitations chapter"
tags:
  - oracle
  - proxy-user
  - timezone
  - wallet
  - tls
  - lob
---

# `ch09:t03` — Wire `proxy_user`, `session_timezone`, Wallet Material, Strict TLS, `LONG`/`CLOB` Tests & OKF

## Objective & Scope Boundary

Complete `#732` part 2 by adding `proxy_user` and configurable `session_timezone`, fixing in-memory `.zip`/PEM wallet forwarding into `oracledb::Config`, wiring `tls_profile="strict"` if upgraded `oracledb` exposes a custom `rustls::ClientConfig` hook (else keeping fail-closed rejection plus an Upstream Blocker Review Note), verifying `LONG`/`CLOB` decoding on Oracle dictionary views (`ALL_VIEWS`, `USER_VIEWS`, `V$SQL_PLAN`), and synchronizing the Oracle OKF knowledge chapters.

Out of scope: ECID propagation (`ch09:t01`), parse-only `Describe` (`ch09:t02`), and edits outside `crates/vertebra-oracle`, `python/vertebra/db/adapters/oracle/`, Oracle tests, and the two listed OKF chapters.

## Bounded Read Manifest

- `crates/vertebra-oracle/Cargo.toml` — inspect upgraded `oracledb` crate version and feature flags.
- `crates/vertebra-oracle/src/config.rs` — `RawOracleOptions`, `OracleClientConfig::validate`, `parse_supported_tls_profile`.
- `crates/vertebra-oracle/src/dialer.rs` — `OracleWalletMaterial`, `resolve_endpoint`, `dial_oracledb_inner`, `DialedOracleSession`.
- `crates/vertebra-oracle/src/seps.rs` — `discover_seps_wallet` and `read_seps_bytes_from_zip` for `auth_mode="external"` SEPS wallets.
- `crates/vertebra-oracle/src/pool.rs` — `build_pool_options_from_py`, `SyncOraclePool::new`, `AsyncOraclePool::new`.
- `crates/vertebra-oracle/src/types.rs` — `decode_oracledb_row` handling of `LONG`, `LONG RAW`, and `CLOB`.
- `crates/vertebra-oracle/src/lib.rs` — `parse_oracle_broker_dsn`.
- `crates/vertebra-oracle/src/client/{extract.rs,py.rs}` — `build_raw_oracle_options`, `SyncOracleClient::new`, `AsyncOracleClient::new`.
- `crates/vertebra-db/src/temp_secret.rs` — mode-`0600` zeroize-before-unlink security pattern to mirror for ephemeral wallet files.
- `python/vertebra/db/adapters/oracle/{_native.pyi,config.py,core.py}` — Python config fields, `pool_key`, `to_client_kwargs`, `normalize_tls_profile`, and stubs.
- `tests/unit/db/adapters/oracle/test_config.py` and `tests/integration/db/test_oracle_native.py` — existing unit and conformance tests.
- `.agents/bundles/knowledge/domains/data/{database-drivers-and-dialers.md,database-driver-limitations.md}` — OKF chapters to update.

## Symbol & Signature Contracts

1. **`proxy_user: Option<String>` (`config.rs`, `dialer.rs`, `pool.rs`, `extract.rs`, `py.rs`, `lib.rs`, `config.py`, `_native.pyi`)**:
   - Add `proxy_user: Option<String>` across `RawOracleOptions`, `OracleClientConfig`[^oracle-config], `OracleConfig`, `SyncOracleClient`, `AsyncOracleClient`, `SyncOraclePool`, `AsyncOraclePool`[^oracle-pool], and `parse_oracle_broker_dsn` (query key `proxy_user`).
   - Validate with `check_opt_no_nul`; reject empty or whitespace-only `Some(...)` with `OracleError::Config`.
   - Wire in `dial_oracledb_inner`[^oracle-dialer] via `ora_cfg = ora_cfg.set_proxy_user(proxy_user.clone())` (confirming exact setter signature on upgraded `oracledb::Config`).
   - Include `proxy_user` in `OracleConfig.pool_key()` and `to_client_kwargs()`[^oracle-py-config].
2. **`session_timezone: Option<String>` (`config.rs`, `dialer.rs`, `pool.rs`, `extract.rs`, `py.rs`, `lib.rs`, `config.py`, `_native.pyi`)**:
   - Add `session_timezone: Option<String>` across all constructors, `parse_oracle_broker_dsn`, `OracleConfig.pool_key()`, and `OracleConfig.to_client_kwargs()`.
   - Add `pub fn validate_session_timezone(raw: &str) -> Result<SessionTimezoneAction, OracleError>` in `config.rs`:
     - `None` -> `SessionTimezoneAction::Set("+00:00".to_owned())` (backwards-compatible UTC default).
     - `"inherit"` (case-insensitive) -> `SessionTimezoneAction::Inherit` (skip `ALTER SESSION SET TIME_ZONE`).
     - Strict `[+-]HH:MM` (`-12:00..=+14:00`, minutes `00..=59`), `"UTC"`, or strict IANA region (`^[A-Za-z][A-Za-z0-9_+-]{0,31}(/[A-Za-z0-9_+-]{1,32}){0,2}$`, max 64 bytes) -> `SessionTimezoneAction::Set(validated)`.
     - All other strings -> `OracleError::Config`.
   - Replace hardcoded `ALTER SESSION SET TIME_ZONE = '+00:00'` in `dial_oracledb_inner` with `match` on `SessionTimezoneAction`.
3. **In-Memory `.zip`/PEM Wallet Material (`dialer.rs`, `seps.rs`, `config.py`)**:
   - Expose optional `pem_cert_data: bytes | None = None` on `OracleConfig` and pass it in `to_client_kwargs()`.
   - In `resolve_endpoint` (`dialer.rs`): when `cfg.wallet_location` is `None` and `cfg.cwallet_sso_data` begins with `b"PK"`, extract with `OracleWalletMaterial::from_zip_bytes` (merging explicit `cfg.pem_cert_data` when also supplied).
   - In `discover_seps_wallet` (`crates/vertebra-oracle/src/seps.rs`[^oracle-seps]): when `cfg.cwallet_sso_data` begins with `b"PK"`, extract `cwallet.sso` (or `ewallet.p12`) via `read_seps_bytes_from_zip(raw)?` instead of returning raw `.zip` bytes so `auth_mode="external"` works with in-memory `.zip` wallets (`OracleConfig(wallet_zip=...)`), returning `OracleError::Auth` if the zip contains neither `cwallet.sso` nor `ewallet.p12`.
   - In `dial_oracledb_inner`: inspect upgraded `oracledb::Config` for native in-memory PEM/wallet loading.
     - If supported natively: pass `resolved.wallet` bytes directly in memory with zero temp files.
     - If upstream still requires a filesystem directory (`set_wallet_location`): materialize an `EphemeralWalletDir` inside `dialer.rs` (Unix `0o700` dir created uniquely via `DirBuilderExt::mode(0o700)`, `0o600` `create_new` files for non-empty `ewallet.pem`, `cwallet.sso`, `tnsnames.ora`, `sqlnet.ora`, redacted `Debug`, zeroize-before-unlink + `remove_dir_all` on `Drop` mirroring `TempSecretFile`[^db-temp-secret]), use it for both in-memory wallet buffers and `.zip` `wallet_location` files, drop immediately after `oracledb::connect` (or attach to `DialedOracleSession` if `oracledb` reads lazily), and record an **Upstream Blocker Review Note**.
4. **Strict TLS (`config.rs`, `dialer.rs`, `core.py`)**:
   - Inspect upgraded `oracledb::Config` for a custom `rustls::ClientConfig` hook.
   - If exposed: wire `vertebra_core::tls::build_rustls_client_config(&TlsClientConfigOptions::new(TlsProfile::Strict))` and accept `tls_profile="strict"` in `config.rs` and `OracleCore.normalize_tls_profile`[^oracle-py-core].
   - If still omitted upstream: keep fail-closed `OracleError::Config` / `ImproperConfigurationError` rejection of `tls_profile="strict"` and log an **Upstream Blocker Review Note** in `database-driver-limitations.md`.
5. **`LONG` / `CLOB` Dictionary Views (`types.rs`, `test_oracle_native.py`)**:
   - Audit `decode_oracledb_row`[^oracle-types] for `LONG` (`DB_TYPE_LONG` -> `type_name == "LONG"`) and `CLOB` (`ALL_VIEWS.TEXT`, `USER_VIEWS.TEXT`, `V$SQL_PLAN.OTHER_XML`), ensuring large strings and `NULL` values decode cleanly without truncation or UTF-8/LOB-locator errors.
6. **OKF Sync**:
   - Update `database-drivers-and-dialers.md`[^okf-drivers] and `database-driver-limitations.md`[^okf-limits] in present tense with all implemented features and any remaining Upstream Blocker Review Notes.

## Edge Cases & Error Semantics

| Case | Guard / Behavior | Expected Result |
| --- | --- | --- |
| `proxy_user=""` or `"   "` or `"app\0user"` | Rejected in `OracleClientConfig::validate` | `OracleError::Config` -> `InterfaceError` |
| `session_timezone="UTC'; DROP TABLE t--"` or `"+15:00"` or `"+05:99"` | Rejected by `validate_session_timezone` before dial | `OracleError::Config` -> `InterfaceError` |
| `session_timezone="inherit"` or `"INHERIT"` | Skips `ALTER SESSION SET TIME_ZONE` | Session preserves database default timezone |
| `session_timezone=None` | Defaults to `'+00:00'` | Preserves backwards-compatible UTC session timezone |
| `session_timezone="America/New_York"` or `"-05:30"` | Validated and applied via `ALTER SESSION SET TIME_ZONE = '...'` | `SESSIONTIMEZONE` matches requested zone |
| `wallet_zip=b"PK..."` bytes or `wallet_location="/path/Wallet.zip"` | Parsed into `OracleWalletMaterial` in `dialer.rs` and extracted via `read_seps_bytes_from_zip` in `seps.rs::discover_seps_wallet` for `auth_mode="external"`; wired natively or via `0o700`/`0o600` zeroized `EphemeralWalletDir` | Never passes raw `.zip` bytes to SEPS parser or raw `.zip` file path to `oracledb::Config::set_wallet_location`; zero plaintext left after `Drop` |
| `EphemeralWalletDir` write fails mid-creation or `oracledb::connect` fails | RAII `Drop` zeroes and unlinks every written file and removes the directory | Zero leaked files in `std::env::temp_dir()` |
| `tls_profile="strict"` when upstream omits `rustls::ClientConfig` | Fail closed in `config.rs` and `core.py` | `OracleError::Config` / `ImproperConfigurationError` + Upstream Blocker Review Note |
| `ALL_VIEWS` / `USER_VIEWS` (`LONG`) and `V$SQL_PLAN` (`CLOB`) with `NULL` and >4 KiB rows | Decoded via `decode_oracledb_row` | Exact text returned as `str` (or `None` for `NULL`) without LOB locator failure |

## Public-Seam Test Blueprint

1. **Rust config tests (`crates/vertebra-oracle/src/config.rs`)**: Table-driven tests for valid/invalid `proxy_user` and `session_timezone` (`None`, `"inherit"`, `"+00:00"`, `"-05:30"`, `"+14:00"`, `"America/New_York"`, `"UTC"`, SQL injection strings, `"+15:00"`, quotes, semicolons, NUL bytes) and `tls_profile` behavior matching upgraded `oracledb`.
2. **Rust dialer, SEPS & ephemeral wallet tests (`crates/vertebra-oracle/src/dialer.rs`, `crates/vertebra-oracle/src/seps.rs`)**: Verify `resolve_endpoint` extracts `b"PK"` zip bytes passed in `cwallet_sso_data` and `pem_cert_data`, verify `discover_seps_wallet` extracts `cwallet.sso` from `b"PK"` zip bytes in `cfg.cwallet_sso_data` for `auth_mode="external"` (and rejects zips missing `cwallet.sso`/`ewallet.p12`), and (if ephemeral fallback is used) verify Unix `0o700` dir / `0o600` file modes, redacted `Debug`, zeroized inode bytes on `Drop`, and cleanup on error.
3. **Python config tests (`tests/unit/db/adapters/oracle/test_config.py`)**: Verify `OracleConfig` accepts `proxy_user`, `session_timezone`, and `pem_cert_data`, reflects `proxy_user` and `session_timezone` in `pool_key()`, and forwards all three in `to_client_kwargs()` and `resolve_pool_kwargs()`.
4. **Live Oracle conformance tests (`tests/integration/db/test_oracle_native.py`)**: Verify `session_timezone` (`"+00:00"`, `"-05:00"`, `"inherit"` via `SELECT SESSIONTIMEZONE FROM dual`), `USER_VIEWS` / `ALL_VIEWS` `LONG` `TEXT` decoding (including a created view with >4 KiB SQL text), and `V$SQL_PLAN` `CLOB` (`OTHER_XML`) decoding (with graceful skip only if privileges on `V$SQL_PLAN` are absent in test user, using `USER_VIEWS` + `ALL_VIEWS` unconditionally plus `TO_CLOB` fallback check).

## Verification

```bash
cargo fmt --all -- --check && cargo check -p vertebra-oracle --no-default-features && cargo test -p vertebra-oracle --lib && cargo clippy -p vertebra-oracle --all-targets -- -D warnings && uv run --no-sync pytest tests/unit/db/adapters/oracle/ -q --tb=short && uv run --no-sync ruff check python/vertebra/db/adapters/oracle/ tests/unit/db/adapters/oracle/ && uv run --no-sync mypy python/vertebra/db/adapters/oracle/ && flow okf validate --strict --json
```

## Acceptance Criteria

- [x] `proxy_user` is validated, included in `pool_key()`, and forwarded to `oracledb::Config::set_proxy_user`.
- [x] `session_timezone` supports `None` (default `'+00:00'`), `"inherit"`, and strictly validated offsets/IANA zones, rejecting malformed or injectable inputs before I/O.
- [x] In-memory `.zip` bytes, `.zip` file paths, and `pem_cert_data` wire into `oracledb` natively (if supported) or via zeroized `0o700`/`0o600` `EphemeralWalletDir` with verified cleanup on `Drop`, and `discover_seps_wallet` in `seps.rs` extracts `cwallet.sso` from `b"PK"` `cfg.cwallet_sso_data` so `auth_mode="external"` works with in-memory `.zip` wallets.
- [x] `tls_profile="strict"` is either wired via custom `rustls::ClientConfig` (if upgraded `oracledb` supports it) or kept fail-closed with an Upstream Blocker Review Note.
- [x] `LONG` and `CLOB` dictionary view conformance tests (`ALL_VIEWS`, `USER_VIEWS`, `V$SQL_PLAN`) are added to `tests/integration/db/test_oracle_native.py`.
- [x] `database-drivers-and-dialers.md` and `database-driver-limitations.md` are updated in present tense and pass `flow okf validate --strict --json`.

## Upstream Blocker Review Notes

- `oracledb = "=26.0.0-beta.7"` does not expose a native in-memory PEM/wallet setter on `oracledb::Config`; `EphemeralWalletDir` materializes only `ewallet.pem` into a Unix `0o700` directory with `0o600` `create_new` file permissions and zeroizes before unlinking on `Drop` (including error paths).
- `oracledb = "=26.0.0-beta.7"` does not expose a custom `rustls::ClientConfig` hook on `oracledb::Config`; `tls_profile="strict"` remains fail-closed in both Rust (`OracleError::Config`) and Python (`ImproperConfigurationError`). Both blockers are documented in `.agents/bundles/knowledge/domains/data/database-driver-limitations.md`.

## Notes & Discoveries

- `OracleConfig.to_client_kwargs()` passes `wallet_zip` bytes inside `cwallet_sso_data`. Both `dialer.rs::resolve_endpoint` and `seps.rs::discover_seps_wallet` handle `b"PK"` zip bytes in `cwallet_sso_data` so SEPS (`auth_mode="external"`) and mTLS in-memory wallet zips both work seamlessly.
- Record every confirmed Upstream Blocker Review Note (exact `oracledb` version checked, missing API name, and fail-closed or zeroized-fallback behavior chosen) in this section and in `.agents/bundles/knowledge/domains/data/database-driver-limitations.md` before finishing the chapter.

[^oracle-config]: `crates/vertebra-oracle/src/config.rs::OracleClientConfig`
[^oracle-dialer]: `crates/vertebra-oracle/src/dialer.rs::dial_oracledb_inner`
[^oracle-seps]: `crates/vertebra-oracle/src/seps.rs::discover_seps_wallet`
[^oracle-pool]: `crates/vertebra-oracle/src/pool.rs::SyncOraclePool`
[^oracle-types]: `crates/vertebra-oracle/src/types.rs::decode_oracledb_row`
[^db-temp-secret]: `crates/vertebra-db/src/temp_secret.rs::TempSecretFile`
[^oracle-py-config]: `python/vertebra/db/adapters/oracle/config.py::OracleConfig`
[^oracle-py-core]: `python/vertebra/db/adapters/oracle/core.py::OracleCore`
[^okf-drivers]: `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md`
[^okf-limits]: `.agents/bundles/knowledge/domains/data/database-driver-limitations.md`
