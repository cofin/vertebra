---
type: Task
id: "ch07:t13"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Align Postgres Protocol transience, Config error type, and broker sslmode (#539)"
description: "Map PostgresError::Config to ImproperConfigurationError, use err.is_transient() for PostgresError::Protocol, and align parse_postgres_broker_dsn sslmode default to verify-full."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-postgres/src/errors.rs:112-131"
  - "src/rs/vertebra-postgres/src/errors.rs:176-210"
  - "src/rs/vertebra-postgres/src/lib.rs:150-185"
  - "src/rs/vertebra-postgres/tests/postgres_wire_tests.rs:35-60"
  - "src/py/tests/unit/db/driver/test_errors.py:1-92"
files:
  - src/rs/vertebra-postgres/src/errors.rs
  - src/rs/vertebra-postgres/src/lib.rs
tests:
  - src/rs/vertebra-postgres/tests/postgres_wire_tests.rs
  - src/py/tests/unit/db/driver/test_errors.py
estimated_loc: 90
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: pg-errors-rs
    resource: repo:src/rs/vertebra-postgres/src/errors.rs::postgres_error_to_py
    title: "PostgreSQL error mapping and transience"
tags:
  - postgres
  - errors
  - sslmode
completed_at: 2026-12-16T20:04:38Z
blocked_reason: null
---

# Task ch07:t13 — Align Postgres Protocol transience, Config error type, and broker sslmode (#539)

## Objective & Scope Boundary

Fix PostgreSQL error mapping and broker DSN `sslmode` defaults in `src/rs/vertebra-postgres/src/errors.rs`[^pg-errors-rs] and `src/rs/vertebra-postgres/src/lib.rs`. Covers the Postgres portion of GitHub issue `#539`.

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/errors.rs:112-131` and `176-210` (`PostgresError::is_transient`, `postgres_error_to_py`)
- `src/rs/vertebra-postgres/src/lib.rs:150-185` (`parse_postgres_broker_dsn`)
- `src/rs/vertebra-postgres/tests/postgres_wire_tests.rs:35-60` and `src/py/tests/unit/db/driver/test_errors.py:1-92`

## Contracts & Edge Cases

- In `postgres_error_to_py`:
  - Map `PostgresError::Config(msg)` to `types.improper_configuration` (`ImproperConfigurationError`, `is_transient=False`) instead of `PyValueError` (update any callers/tests expecting `ImproperConfigurationError` if needed, noting `ImproperConfigurationError` in `vertebra.typing` / `db_errors`).
  - Split `PostgresError::Transport(msg) | PostgresError::Protocol(msg)` so `Transport` passes `transient` (`true`) and `Protocol` passes `transient` (`false`, matching `PostgresError::is_transient()`).
- In `parse_postgres_broker_dsn` (`src/rs/vertebra-postgres/src/lib.rs:163`), align default `raw.sslmode` with `RawPostgresOptions::new`: default to `"verify-full"` when `?sslmode=` is omitted and the DSN is not a unix socket.

## Test Matrix

- Extend `src/rs/vertebra-postgres/tests/postgres_wire_tests.rs` and `src/py/tests/unit/db/driver/test_errors.py`:
  - `PostgresError::Protocol` surfaces `is_transient == False` in Python (`ConnectionFailure` or mapped exception).
  - `PostgresError::Config` surfaces `ImproperConfigurationError` in Python.
  - `parse_postgres_broker_dsn("postgresql://user@db.example.com/app")` defaults `sslmode` to `VerifyFull`, while explicit `?sslmode=prefer` and unix-socket DSNs honor their overrides.

## Verification

```bash
make dev-ext EXT=postgres && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test postgres_wire_tests && uv run --no-sync ruff check src/py/tests/unit/db/driver/test_errors.py && uv run --no-sync pytest src/py/tests/unit/db/driver/test_errors.py -q --tb=short
```

## Acceptance Criteria

- Issue `#539` Postgres `Protocol` transience, `Config` error class, and broker DSN `sslmode` defaults pass in Rust and Python tests.

## Notes & Discoveries

- `parse_postgres_broker_dsn` was made `pub` in `src/rs/vertebra-postgres/src/lib.rs` so `tests/postgres_wire_tests.rs` can test it directly, and `Url::ParseError::EmptyHost` handling was added for unix-socket DSNs with `user@/` authority syntax (such as `postgresql://user@/app?host=/var/run/postgresql`).
- Ran scoped `cargo fmt`, `cargo clippy -p vertebra-postgres --all-targets -- -D warnings`, `ruff check`, `ruff format --check`, `mypy`, and `mypy.stubtest vertebra._postgres` instead of repo-wide `make lint` to avoid mutating files owned by concurrent `ch07` workers; used `UV_CACHE_DIR=/tmp/uv-cache` in the sandbox.
