---
type: Task
id: "ch03-db2:t15"
chapter_id: ch03-db2
title: "Implement shared PyO3 config, token, and lease helpers"
description: "Add build_config_from_kwargs, the Python token provider bridge, run_sync, and the single-release lease slot shared by sync and async classes."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t03"
  - "ch03-db2:t14"
read_set:
  - "src/rs/vertebra-mssql/src/lib.rs:51-67"
  - "src/rs/vertebra-db/src/lease_guard.rs:1-60"
files:
  - src/rs/vertebra-db2/src/py_common.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 200
plan_revision: 3
plan_commit: ca4b96e4
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T23:30:00Z"
commit: null
sources:
  - id: mssql-lib
    resource: src/rs/vertebra-mssql/src/lib.rs
    title: "Reference SyncCompletionQueue GIL detach helper"
  - id: lease-guard
    resource: src/rs/vertebra-db/src/lease_guard.rs
    title: "LeaseGuard single-release contract"
tags:
  - db2
  - rust
  - pyo3
---

# Implement shared PyO3 config, token, and lease helpers

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/py_common.rs` and add `pub mod py_common;` to `src/lib.rs`. Sync and async PyO3 classes (`t16`, `t17`, `t18`) share these helpers instead of copying them.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/lib.rs:51-67` [^mssql-lib]
- `src/rs/vertebra-db/src/lease_guard.rs:1-60` [^lease-guard]

## Contracts & Edge Cases

- `pub(crate) fn run_sync<F, T>(py: Python<'_>, fut: F) -> T` runs `fut` on `db_runtime_handle()` under `py.detach` with `SyncCompletionQueue`.
- `pub(crate) fn build_config_from_kwargs(dsn: Option<&str>, kwargs: Option<&Bound<'_, PyDict>>) -> Result<Db2ClientConfig, Db2Error>` accepts `dsn`, `host`, `port`, `database`, `user`, `password`, `application_name`, `current_schema`, `security`, `secmec`, `tls_enabled`, `tls_profile`, `trust_server_certificate`, `ca_pem`, `server_name`, `krb_token`, `krb_principal`, `token_provider`, `connect_timeout_ms`, `query_timeout_ms`, `pool_min_size`, `pool_max_size`, `statement_cache_capacity`, `fetch_batch_size`, `lob_chunk_size`, then calls `Db2ClientConfig::validate`. Unknown keys raise `Db2Error::programming`.
- `krb_token` accepts `bytes` or `bytearray` (read under `with_critical_section`) and becomes `Db2TokenSource::Static`; empty bytes fail.
- `token_provider` must be a sync callable. It becomes `Db2TokenSource::Provider` wrapping `Py<PyAny>`; each call runs `Python::attach(|py| callable.call0(py)?.extract::<Vec<u8>>())`. An awaitable or non-bytes result returns `Db2Error::config("token_provider must return bytes")`.
- `krb_token` together with `token_provider` raises `Db2Error::config`.
- `pub(crate) struct LeaseSlot` wraps `Mutex<Option<LeaseGuard>>`: `attach(release)`, `release()`, and `Drop` all release at most once.
- `pub(crate) fn redacted_repr(class: &str, cfg: &Db2ClientConfig) -> String` omits password and tokens.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Kwargs override DSN | `dsn` plus `port=50010` | Port `50010`. |
| Unknown kwarg | `foo=1` | `Db2Error::programming`. |
| Static token | `krb_token=b"t"`, `pool_max_size=5` | `Gssapi` auth, `pool_max_size == 1`. |
| Provider token | `token_provider=lambda: b"t"` | `Provider` source; calling it returns `b"t"`. |
| Bad provider result | `token_provider=lambda: "x"` | `Db2Error::config`. |
| Both token forms | `krb_token` and `token_provider` | `Db2Error::config`. |
| Lease single release | `attach`, `release`, drop | Python callback runs once. |
| Repr redaction | password and token set | Neither appears. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib py_common:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet -- -D warnings
```

## Acceptance Criteria

- Sync and async classes share one kwargs parser, token bridge, and lease slot.
- Provider tokens are fetched per connect through a sync Python call.

[^mssql-lib]: `src/rs/vertebra-mssql/src/lib.rs` — Reference SyncCompletionQueue GIL detach helper.
[^lease-guard]: `src/rs/vertebra-db/src/lease_guard.rs` — LeaseGuard single-release contract.
