---
type: Task
id: "ch04:t06"
chapter_id: ch04-postgres-and-oracle
title: "Tighten Postgres pool reset detection and use monotonic Google Cloud token cache clock (#457)"
description: "Harden is_clean_oneshot_query and query_oneshot session-mutation detection in pool.rs and track monotonic Instant freshness on an internal cache wrapper in gcp_auth/cache.rs and ScopedLoginSnapshot in postgres/credentials.rs."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch04:t04"
read_set:
  - "src/rs/vertebra-postgres/src/pool.rs:383-419"
  - "src/rs/vertebra-postgres/src/pool.rs:1055-1083"
  - "src/rs/vertebra-core/src/gcp_auth/cache.rs:35-55"
  - "src/rs/vertebra-core/src/gcp_auth/cache.rs:750-820"
  - "src/rs/vertebra-postgres/src/credentials.rs:125-246"
  - "src/rs/vertebra-core/tests/it/gcp_auth.rs:195-275"
  - "src/py/tests/unit/db/adapters/postgres/test_pools.py:1012-1043"
files:
  - src/rs/vertebra-postgres/src/pool.rs
  - src/rs/vertebra-core/src/gcp_auth/cache.rs
  - src/rs/vertebra-postgres/src/credentials.rs
tests:
  - src/rs/vertebra-core/tests/it/gcp_auth.rs
  - src/py/tests/unit/db/adapters/postgres/test_pools.py
estimated_loc: 150
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: pg-clean-oneshot
    resource: repo:src/rs/vertebra-postgres/src/pool.rs::is_clean_oneshot_query
    title: "Pool clean oneshot reset-bypass predicate"
  - id: gcp-token-cache
    resource: repo:src/rs/vertebra-core/src/gcp_auth/cache.rs::GcpTokenCache.get_cached
    title: "GcpTokenCache freshness evaluation"
  - id: pg-creds
    resource: repo:src/rs/vertebra-postgres/src/credentials.rs::ScopedLoginSnapshot
    title: "PostgreSQL IAM token snapshot freshness"
tags:
  - postgres
  - pool-reset
  - gcp-auth
  - monotonic-clock
completed_at: 2026-12-16T01:53:24Z
blocked_reason: null
---

# Task ch04:t06 — Tighten Postgres pool reset detection and use monotonic Google Cloud token cache clock (#457)

## Objective & Scope Boundary

Complete the two Rust runtime fixes in GitHub issue `#457`. Tighten `is_clean_oneshot_query` in `src/rs/vertebra-postgres/src/pool.rs`[^pg-clean-oneshot] so session-mutating statements never bypass pool reset. Add monotonic `Instant` deadline tracking in `GcpTokenCache`[^gcp-token-cache] and `src/rs/vertebra-postgres/src/credentials.rs`[^pg-creds] so wall-clock jumps cannot keep expired tokens cached.

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/pool.rs:383-419` (`PostgresPool::query_oneshot` clean-return check) and `1055-1083` (`is_clean_oneshot_query`)
- `src/rs/vertebra-core/src/gcp_auth/cache.rs:35-55` (`GcpTokenCache` fields) and `750-820` (`get_cached`, `needs_refresh`, `get_or_refresh_with_force`)
- `src/rs/vertebra-postgres/src/credentials.rs:125-246` (`StaticLoginCredential::ensure_usable`, `ScopedLoginSnapshot::ensure_usable`)
- `src/rs/vertebra-core/tests/it/gcp_auth.rs:195-275`
- `src/py/tests/unit/db/adapters/postgres/test_pools.py:1012-1043`

## Contracts & Edge Cases

- In `src/rs/vertebra-postgres/src/pool.rs` (`is_clean_oneshot_query` and `query_oneshot`):
  - In `is_clean_oneshot_query(sql, command_tag)`, return `false` if `sql` contains multi-statement `;` outside quoted literals/comments, `SET ` / `RESET ` / `LISTEN ` / `UNLISTEN ` / `PREPARE ` / `DEALLOCATE ` / `DISCARD ` / `NOTIFY ` / `BEGIN` / `START TRANSACTION`, or session-mutating helper names (`set_config`, `pg_advisory_`, `advisory`, `temp`, `unlogged`).
  - In `PostgresPool::query_oneshot` (`src/rs/vertebra-postgres/src/pool.rs:383-419`), also require that `conn.notifications` is empty and `parameter_status` did not change during the exchange before calling `lease.return_clean()`.
- In `vertebra-core/src/gcp_auth/cache.rs` and `vertebra-postgres/src/credentials.rs`:
  - Keep `GcpTokenSnapshot` unchanged (do not modify `gcp_auth/source.rs` or `gcp_auth/capsule.rs`).
  - In `gcp_auth/cache.rs`, wrap the cached `Arc<GcpTokenSnapshot>` inside an internal struct (for example `CachedToken { snapshot: Arc<GcpTokenSnapshot>, monotonic_expires_at: Instant }`) storing the monotonic deadline derived from `Instant::now() + remaining_ttl` at fetch time.
  - In `vertebra-postgres/src/credentials.rs`, store `monotonic_expires_at: Instant` on `ScopedLoginSnapshot` alongside `snapshot: GcpTokenSnapshot` (updating `ScopedLoginSnapshot::new` and `ensure_usable`).
  - Check freshness against BOTH the monotonic deadline (`now_instant + Duration::from_millis(refresh_skew_ms) < monotonic_expires_at`) and wall-clock `now_unix_ms.saturating_add(refresh_skew_ms) < expires_at_unix_ms` (providing a test helper accepting `(now_unix_ms, now_instant)`) so backward NTP clock steps never revive an expired token and forward jumps still respect wall expiry.

## Test Matrix

- Add Rust tests in `src/rs/vertebra-core/tests/it/gcp_auth.rs` proving backward wall-clock skew cannot return an expired `GcpTokenSnapshot` as fresh.
- Add Rust unit tests in `src/rs/vertebra-postgres/src/pool.rs` and Python tests in `src/py/tests/unit/db/adapters/postgres/test_pools.py` proving `SET`, `LISTEN`, `PREPARE`, and multi-statement queries trigger `DISCARD ALL` reset instead of `return_clean()`.

## Verification

```bash
make dev-ext EXT=postgres && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --test it gcp_auth && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres pool && uv run --no-sync ruff check src/py/tests/unit/db/adapters/postgres/test_pools.py && uv run --no-sync mypy src/py/tests/unit/db/adapters/postgres/test_pools.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_pools.py -q --tb=short
```

## Acceptance Criteria

- Rust halves of `#457` pass: session-mutating queries trigger full reset and token cache expiry uses monotonic clock bounds.
- `make dev-ext EXT=postgres`, Rust tests, `ruff`, `mypy`, and `test_pools.py` pass with zero errors.

## Notes & Discoveries

- `GcpAuthSource::Static` defaults `expires_at_unix_ms` to `u64::MAX / 2` when omitted, which overflows `Instant` if added directly; `monotonic_deadline_from_unix` caps the monotonic TTL at 100 years and uses `checked_add` when evaluating skew.
- `ScopedLoginSnapshot::new` pulls the original `monotonic_expires_at` from `GcpTokenCache::monotonic_deadline_for_generation` for dynamic tokens and anchors static/standalone snapshots to `(now_unix_ms, now_instant)` so `ManualClock` wire tests remain deterministic.
- `PostgresPool::query_oneshot_cancellable` detects `parameter_status` changes via `(lease.parameters.len(), hash_parameters(&lease.parameters))` without allocating a `BTreeMap` clone on the hot path.
- Verification ran against local `TcpListener` / `_ScriptedSingleCallPoolServer` loopback mocks; live Docker PostgreSQL and live Google Cloud OAuth endpoints were not exercised in this task run.
