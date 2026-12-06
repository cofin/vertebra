---
type: Task
id: "ch03-db2:t15"
chapter_id: ch03-db2
title: "Implement shared PyO3 config and token helpers"
description: "Add build_config_from_kwargs, the Python token provider bridge, and redacted_repr while reusing vertebra-db run_sync_with_completion_queue, LeaseSlot, py_bytes, and arrow_ffi."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t03"
  - "ch03-db2:t14"
read_set:
  - "src/rs/vertebra-db/src/py_async.rs:1-65"
  - "src/rs/vertebra-db/src/lease_guard.rs:1-60"
  - "src/rs/vertebra-db/src/py_bytes.rs::copy_bytes_like"
  - "src/rs/vertebra-db/src/arrow_ffi.rs:1-60"
files:
  - src/rs/vertebra-db2/src/py_common.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 140
plan_revision: 4
plan_commit: a75234db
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
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: db-py-async
    resource: src/rs/vertebra-db/src/py_async.rs
    title: "Shared PyO3 Tokio bridge and hoisted run_sync_with_completion_queue"
  - id: lease-guard
    resource: src/rs/vertebra-db/src/lease_guard.rs
    title: "Shared LeaseGuard and hoisted LeaseSlot single-release contract"
  - id: cleanup-py-bytes
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/tasks/t10-db-python-bytes-helpers.md
    title: "Hoisted vertebra_db::py_bytes critical-section buffer helpers"
  - id: cleanup-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "R3 shared helpers and PA-22 mutex poison recovery policy"
tags:
  - db2
  - rust
  - pyo3
---

# Implement shared PyO3 config and token helpers

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/py_common.rs` and add `pub mod py_common;` to `src/lib.rs`. Reuse hoisted `vertebra_db::py_async::run_sync_with_completion_queue` [^db-py-async], `vertebra_db::lease_guard::LeaseSlot` [^lease-guard], `vertebra_db::py_bytes::{copy_bytes_like, copy_contiguous_buffer}` [^cleanup-py-bytes], and `vertebra_db::arrow_ffi` instead of re-implementing them locally [^cleanup-spec]. Sync and async PyO3 classes (`t16`, `t17`, `t18`) share `build_config_from_kwargs` and `redacted_repr` from this module.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_async.rs:1-65`
- `src/rs/vertebra-db/src/lease_guard.rs:1-60`
- `src/rs/vertebra-db/src/py_bytes.rs::copy_bytes_like`
- `src/rs/vertebra-db/src/arrow_ffi.rs:1-60`

## Contracts & Edge Cases

- Re-export or import hoisted `vertebra_db::py_async::run_sync_with_completion_queue` and `vertebra_db::lease_guard::LeaseSlot` directly from `vertebra-db` (`pyo3` feature); do not define local `run_sync` or `LeaseSlot` duplicates.
- `pub(crate) fn build_config_from_kwargs(dsn: Option<&str>, kwargs: Option<&Bound<'_, PyDict>>) -> Result<Db2ClientConfig, Db2Error>` accepts `dsn`, `host`, `port`, `database`, `user`, `password`, `application_name`, `current_schema`, `security`, `secmec`, `tls_enabled`, `tls_profile`, `trust_server_certificate`, `ca_pem`, `server_name`, `krb_token`, `krb_principal`, `token_provider`, `connect_timeout_ms`, `query_timeout_ms`, `pool_min_size`, `pool_max_size`, `statement_cache_capacity`, `fetch_batch_size`, `lob_chunk_size`, then calls `Db2ClientConfig::validate`. Unknown keys raise `Db2Error::programming`.
- Extract `krb_token` and `ca_pem` using `vertebra_db::py_bytes::{copy_bytes_like, copy_contiguous_buffer}` (critical-section safe for `bytearray` and contiguous buffers); empty bytes fail.
- `token_provider` must be a sync callable. It becomes `Db2TokenSource::Provider` wrapping `Py<PyAny>`; each call runs `Python::attach(|py| callable.call0(py)?.extract::<Vec<u8>>())`. An awaitable or non-bytes result returns `Db2Error::config("token_provider must return bytes")`.
- `krb_token` together with `token_provider` raises `Db2Error::config`.
- Any `std::sync::Mutex` lock in this module recovers via `.unwrap_or_else(PoisonError::into_inner)` or `vertebra_db::py_cursor::lock_state` (PA-22) [^cleanup-spec].
- `pub(crate) fn redacted_repr(class: &str, cfg: &Db2ClientConfig) -> String` omits password and tokens.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Kwargs override DSN | `dsn` plus `port=50010` | Port `50010`. |
| Unknown kwarg | `foo=1` | `Db2Error::programming`. |
| Static token | `krb_token=bytearray(b"t")`, `pool_max_size=5` | `Gssapi` auth via `py_bytes`, `pool_max_size == 1`. |
| Provider token | `token_provider=lambda: b"t"` | `Provider` source; calling it returns `b"t"`. |
| Bad provider result | `token_provider=lambda: "x"` | `Db2Error::config`. |
| Both token forms | `krb_token` and `token_provider` | `Db2Error::config`. |
| Lease single release | `LeaseSlot` `attach`, `release`, drop | Python callback runs once. |
| Repr redaction | password and token set | Neither appears. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib py_common:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet -- -D warnings
```

## Acceptance Criteria

- Sync and async classes share one kwargs parser and token bridge, and reuse `run_sync_with_completion_queue`, `LeaseSlot`, and `py_bytes` from `vertebra-db` with zero local copies.
- Provider tokens are fetched per connect through a sync Python call.

[^db-py-async]: `src/rs/vertebra-db/src/py_async.rs` — Shared PyO3 Tokio bridge and hoisted `run_sync_with_completion_queue`.
[^lease-guard]: `src/rs/vertebra-db/src/lease_guard.rs` — Shared `LeaseGuard` and hoisted `LeaseSlot` single-release contract.
[^cleanup-py-bytes]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/tasks/t10-db-python-bytes-helpers.md` — Hoisted `vertebra_db::py_bytes` critical-section buffer helpers.
[^cleanup-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — R3 shared helpers and PA-22 mutex poison recovery policy.
