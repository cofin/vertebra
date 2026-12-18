---
type: Task
id: "ch06:t11"
chapter_id: ch06-mssql-db2-sybase-mongodb-datafusion
title: "Sybase broker pooling, ] validation test, and opt-in plaintext retry (#542)"
description: "Add bounded connection pooling honoring max_size in SybaseBrokerBackend, require explicit opt-in before SybasePasswordEncryption::Auto falls back to plaintext login, and verify ] database-name rejection."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-sybase/src/broker.rs:218-346"
  - "src/rs/vertebra-sybase/src/session.rs:200-295"
  - "src/rs/vertebra-sybase/src/config.rs:130-228"
  - "src/rs/vertebra-sybase/src/config.rs:317-403"
files:
  - src/rs/vertebra-sybase/src/broker.rs
  - src/rs/vertebra-sybase/src/session.rs
  - src/rs/vertebra-sybase/src/config.rs
tests:
  - src/py/tests/unit/db/adapters/sybase/test_config.py
estimated_loc: 210
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b663cba5b
sources:
  - id: sybase-broker
    resource: "repo:src/rs/vertebra-sybase/src/broker.rs::SybaseBrokerBackend"
    title: "Sybase SHM broker backend"
  - id: sybase-session
    resource: "repo:src/rs/vertebra-sybase/src/session.rs::SybaseSession"
    title: "Sybase TDS 5.0 session and ENCRYPT4 login negotiation"
tags:
  - sybase
  - broker
  - pooling
  - security
completed_at: 2026-12-16T15:45:32Z
blocked_reason: null
---

# Task ch06:t11 — Sybase broker pooling, ] validation test, and opt-in plaintext retry (#542)

## Objective & Scope Boundary

Add bounded multi-connection pooling honoring `max_size` to `SybaseBrokerBackend`, require explicit `allow_plaintext_login` opt-in before `SybasePasswordEncryption::Auto` retries plaintext login in `SybaseSession::connect`, and verify `]` rejection in `validate_database_name` across Rust and Python[^sybase-broker][^sybase-session]. Covers the Sybase portion of GitHub issue `#542`.

## Bounded Read Manifest

- `src/rs/vertebra-sybase/src/broker.rs:218-346` (`SybaseBrokerBackend::open_pool`, `execute`, `close_pool`)
- `src/rs/vertebra-sybase/src/session.rs:200-295` (`SybasePasswordEncryption::Auto` `RetryPlain` fallback)
- `src/rs/vertebra-sybase/src/config.rs:130-228` and `317-403` (`SybaseClientConfig`, `validate_database_name`, `from_dsn`)

## Contracts & Edge Cases

- In `src/rs/vertebra-sybase/src/broker.rs`:
  - Replace single-`SybaseClient` storage in `BrokerPoolRegistry<SybaseClient>` with a bounded `SybaseBrokerPool` struct holding `config: SybaseClientConfig`, `max_size: usize`, `idle: Mutex<VecDeque<Arc<SybaseClient>>>`, `semaphore: Arc<tokio::sync::Semaphore>` (`max_size` permits), and `active: Mutex<Vec<Arc<SybaseClient>>>` (or pooled connection checkout/return) so concurrent `execute` calls run against up to `max_size` independent `SybaseClient` instances instead of serializing on a single connection.
  - Ensure `DbRpcOp::Cancel` cancels all active clients in that pool and `close_pool` closes all idle/active clients cleanly.
- In `src/rs/vertebra-sybase/src/config.rs` and `session.rs`:
  - Add `pub allow_plaintext_login: bool` (defaulting to `false`, parsed from `allow_plaintext_login` DSN query param) on `SybaseClientConfig`.
  - In `SybaseSession::connect` / `connect_attempt`, only emit `LoginAttemptOutcome::RetryPlain` when `config.password_encryption == SybasePasswordEncryption::Auto && config.allow_plaintext_login`; otherwise return the auth failure immediately. Keep `SybasePasswordEncryption::Disabled` explicit for plaintext-only servers.
  - Keep `validate_database_name` rejecting `]` (`src/rs/vertebra-sybase/src/config.rs:220`) and add explicit regression tests covering DSN/config/with_database paths.

## Test Matrix

- Add Rust `#[cfg(test)]` tests in `broker.rs`, `session.rs` (loopback TDS), and `config.rs` verifying:
  - `SybaseBrokerBackend::open_pool(dsn, max_size)` honors `max_size > 1` for concurrent checkout/execution and `max_size == 0` fails cleanly.
  - `SybasePasswordEncryption::Auto` rejects plaintext fallback when `allow_plaintext_login` is `false` and retries plaintext only when `allow_plaintext_login == true`.
  - `validate_database_name` rejects `db]injection` in `from_dsn` and `with_database`.
- Extend `src/py/tests/unit/db/adapters/sybase/test_config.py` verifying `SybaseConfig` rejects `]` in `database` across `from_url`, `for_database`, and constructor paths (confirming Python parity).

## Verification

```bash
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-sybase --all-targets -- -D warnings) && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase && make dev-ext EXT=sybase && uv run --no-sync pytest src/py/tests/unit/db/adapters/sybase/test_config.py -q --tb=short
```

## Acceptance Criteria

- `SybaseBrokerBackend` pools up to `max_size` concurrent clients cleanly.
- `SybasePasswordEncryption::Auto` never downgrades to plaintext login without explicit `allow_plaintext_login` opt-in.
- `]` in database names is rejected and tested in both Rust and Python.

## Notes & Discoveries

- `allow_plaintext_login` is added on `SybaseClientConfig` (default `false`) and parsed from DSN query strings (`allow_plaintext_login`); `py_sync.rs`, `py_async.rs`, and `src/py/vertebra/db/adapters/sybase/config.py` keyword surfaces were outside `ch06:t11` owned files and left untouched.
- Verification ran scoped Rust and Python checks rather than global `make lint` (`_lint-fix`) to avoid modifying files owned by concurrent `ch06` workers; `UV_CACHE_DIR=/tmp/uv-cache` was used in the sandbox.
