---
type: Task
id: "ch07:t06"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Fail fast on Postgres channel_binding=require with unsupported cert OID (#538)"
description: "Propagate PostgresError::UnsupportedAuth from extract_tls_server_end_point instead of returning Ok(None) when channel_binding is require."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch07:t04"
read_set:
  - "src/rs/vertebra-postgres/src/tls.rs:105-155"
  - "src/rs/vertebra-postgres/src/binding.rs:14-79"
  - "src/rs/vertebra-postgres/tests/postgres_tls_wire_tests.rs:530-560"
  - "src/rs/vertebra-postgres/tests/postgres_tls_wire_tests.rs:710-838"
files:
  - src/rs/vertebra-postgres/src/tls.rs
tests:
  - src/rs/vertebra-postgres/tests/postgres_tls_wire_tests.rs
estimated_loc: 65
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: pg-tls-rs
    resource: repo:src/rs/vertebra-postgres/src/tls.rs::extract_tls_server_end_point
    title: "PostgreSQL TLS channel binding extractor"
tags:
  - postgres
  - tls
  - channel-binding
completed_at: 2026-12-16T20:02:14Z
blocked_reason: null
---

# Task ch07:t06 — Fail fast on Postgres channel_binding=require with unsupported cert OID (#538)

## Objective & Scope Boundary

Stop masking `PostgresError::UnsupportedAuth` into `Ok(None)` in `extract_tls_server_end_point` (`src/rs/vertebra-postgres/src/tls.rs`)[^pg-tls-rs] when `config.channel_binding == ChannelBindingPolicy::Require`, and update `postgres_tls_wire_tests.rs` for `TlsProfile::Strict` (`SECP384R1MLKEM1024`) and non-SASL `channel_binding=require` rejection. Covers the Postgres channel-binding portion of GitHub issue `#538`.

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/tls.rs:105-155` (`connect`, `extract_tls_server_end_point`)
- `src/rs/vertebra-postgres/src/binding.rs:14-79` (`tls_server_end_point`)
- `src/rs/vertebra-postgres/tests/postgres_tls_wire_tests.rs:530-560` and `710-838`

## Contracts & Edge Cases

- Pass `config.channel_binding` (or `require_channel_binding: bool`) into `extract_tls_server_end_point(&upgraded, config.channel_binding)`:
  - When `ChannelBindingPolicy::Require` and `tls_server_end_point(...)` returns `Err(PostgresError::UnsupportedAuth(msg))`, return `Err(PostgresError::UnsupportedAuth(msg))` immediately before sending `StartupMessage` or entering password/trust auth.
  - When `ChannelBindingPolicy::Prefer`, keep `Err(PostgresError::UnsupportedAuth(_)) => Ok(None)` so Ed25519/Ed448 certificates still fall back to `SCRAM-SHA-256` cleanly.
  - When `ChannelBindingPolicy::Disable`, skip binding error propagation (`Ok(None)`).

## Test Matrix

- Extend `src/rs/vertebra-postgres/tests/postgres_tls_wire_tests.rs`:
  - Ed25519 server certificate with `channel_binding="require"` fails fast with `PostgresError::UnsupportedAuth` before `StartupMessage` is transmitted (even if the server would have sent `AuthenticationOk` or `CleartextPassword`).
  - Ed25519 server certificate with `channel_binding="prefer"` continues to degrade cleanly to `SCRAM-SHA-256`.
  - Verify `TlsProfile::Strict` handshake tests succeed with `SECP384R1MLKEM1024` in the offered groups.

## Verification

```bash
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-postgres --all-targets -- -D warnings) && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test postgres_tls_wire_tests
```

## Acceptance Criteria

- Issue `#538` Postgres `channel_binding="require"` fast-fail criteria pass with zero regression on `prefer` or `disable`.
