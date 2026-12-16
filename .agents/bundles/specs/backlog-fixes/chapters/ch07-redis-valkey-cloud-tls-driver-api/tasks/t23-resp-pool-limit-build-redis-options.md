---
type: Task
id: "ch07:t23"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Enforce active checkout pool limit and forward Redis options in RespConfig (#540)"
description: "Bound active RESP pool checkouts with pool_max_size, forward TLS/timeout/Sentinel options in RespConfig::build_redis, verify TLS handshake signatures, and add sqlstate/vendor_code to RespError."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch07:t04"
read_set:
  - "src/rs/vertebra-resp/src/client.rs:80-115"
  - "src/rs/vertebra-resp/src/client.rs:391-462"
  - "src/rs/vertebra-resp/src/config.rs:335-374"
  - "src/rs/vertebra-resp/src/config.rs:828-1085"
  - "src/rs/vertebra-resp/src/error.rs:140-269"
  - "src/rs/vertebra-redis/tests/redis_client.rs:1-110"
  - "src/rs/vertebra-valkey/tests/valkey_client.rs:640-700"
files:
  - src/rs/vertebra-resp/src/client.rs
  - src/rs/vertebra-resp/src/config.rs
  - src/rs/vertebra-resp/src/error.rs
tests:
  - src/rs/vertebra-redis/tests/redis_client.rs
  - src/rs/vertebra-valkey/tests/valkey_client.rs
estimated_loc: 190
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: resp-client-rs
    resource: repo:src/rs/vertebra-resp/src/client.rs::RespEngine
    title: "RESP connection pool and checkout ceiling"
  - id: resp-config-rs
    resource: repo:src/rs/vertebra-resp/src/config.rs::RespConfig.build_redis
    title: "RespConfig::build_redis and TLS verifier"
tags:
  - resp
  - redis
  - valkey
  - pooling
completed_at: 2026-12-16T20:18:18Z
blocked_reason: null
---

# Task ch07:t23 — Enforce active checkout pool limit and forward Redis options in RespConfig (#540)

## Objective & Scope Boundary

Enforce a true active-connection ceiling in `RespEngine` (`src/rs/vertebra-resp/src/client.rs`)[^resp-client-rs], forward Redis TLS/mTLS/timeout/Sentinel options in `RespConfig::build_redis` (`src/rs/vertebra-resp/src/config.rs`)[^resp-config-rs], verify handshake signatures properly, and expose `sqlstate`/`vendor_code` on `RespError` (`src/rs/vertebra-resp/src/error.rs`). Covers GitHub issue `#540` only.

## Bounded Read Manifest

- `src/rs/vertebra-resp/src/client.rs:80-115` and `391-462` (`RespEngine`, `checkout_connection`, `return_connection`)
- `src/rs/vertebra-resp/src/config.rs:335-374` (`InsecureServerCertVerifier`) and `828-1085` (`RespConfig::build_redis`)
- `src/rs/vertebra-resp/src/error.rs:140-269` (`RespError`, `to_py_err`)
- `src/rs/vertebra-redis/tests/redis_client.rs:1-110` and `src/rs/vertebra-valkey/tests/valkey_client.rs:640-700`

## Contracts & Edge Cases

- **Active pool limit (`client.rs`)**: Add an `Arc<tokio::sync::Semaphore>` sized to `config.pool_max_size.max(1)` on `RespEngine`. In `checkout_connection`, acquire an `OwnedSemaphorePermit` with `tokio::time::timeout(self.config.connect_timeout, ...)` (returning `RespError::operational(..., true)` or `PoolExhausted` on timeout) and bind the permit to a `CheckedOutConnection { conn, permit }` wrapper so dropping or returning the connection always releases the permit even on task cancellation.
- **`RespConfig::build_redis` (`config.rs`)**: Accept optional `RedisBuildOptions` or explicit options for `connect_timeout_ms`, `command_timeout_ms`, `tls_ca_pem`, `tls_cert_pem`, `tls_key_pem`, `tls_server_name`, `tls_insecure`, `sentinel_username`, `sentinel_password`, and `verify_sentinel_role`, wiring them into `build_rustls_client_config` and the returned `RespConfig` (keeping existing callers working cleanly via a defaults struct or `Option` args).
- **TLS signature verification & `tls_insecure` (`config.rs`)**: In `InsecureServerCertVerifier`, delegate `verify_tls12_signature` and `verify_tls13_signature` to `rustls::crypto::verify_tls12_signature` / `verify_tls13_signature` using `self.0.signature_verification_algorithms` rather than blindly asserting valid signatures, and document `tls_insecure` as opt-in for local/test servers only.
- **`RespError` metadata (`error.rs`)**: Add `pub sqlstate: Option<String>` and `pub vendor_code: Option<i64>` fields on `RespError` (forwarding both to `instantiate_db_exc` in `to_py_err`).

## Test Matrix

- Extend `src/rs/vertebra-redis/tests/redis_client.rs` and `src/rs/vertebra-valkey/tests/valkey_client.rs`:
  - Concurrent tasks exceeding `pool_max_size` block on checkout and never open more than `pool_max_size` simultaneous sockets; checkout timeout fires cleanly when held.
  - `RespConfig::build_redis` forwards timeouts, custom `tls_ca_pem`/mTLS, and `sentinel_username`/`sentinel_password`.
  - `InsecureServerCertVerifier` delegates handshake signature verification.

## Verification

```bash
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-resp -p vertebra-redis -p vertebra-valkey --all-targets -- -D warnings) && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-resp -p vertebra-redis -p vertebra-valkey
```

## Acceptance Criteria

- Issue `#540` criteria pass: active pool limit, Redis option forwarding, TLS handshake signature verification, and `RespError` metadata pass in `vertebra-resp`, `vertebra-redis`, and `vertebra-valkey` tests.
