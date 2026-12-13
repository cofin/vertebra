---
type: Task
id: "ch03:t08"
chapter_id: ch03-sqlspec-data-plane
title: "Expose direct wire encoding, raw JSON mode, and fetch_structs on Postgres pools and _postgres.pyi"
description: "Add single-call fetch_json_bytes, fetch_msgpack_bytes, fetch_raw_json_value, fetch_structs, and json_decode_mode forwarding to SyncPostgresPool and AsyncPostgresPool in python_pool.rs and update src/py/vertebra/_postgres.pyi stubs."
worksheet_format: full
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t05"
read_set:
  - "src/rs/vertebra-postgres/src/python_pool.rs:240-440"
  - "src/rs/vertebra-postgres/src/python_pool.rs:620-820"
  - "src/py/vertebra/_postgres.pyi:1-220"
  - "src/py/tests/unit/db/adapters/postgres/test_pools.py:1-120"
files:
  - src/rs/vertebra-postgres/src/cursor.rs
  - src/rs/vertebra-postgres/src/python_pool.rs
  - src/py/vertebra/_postgres.pyi
tests:
  - src/py/tests/unit/db/adapters/postgres/test_pools.py
estimated_loc: 180
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: 47be52fc
sources:
  - id: pg-pool
    resource: "repo:src/rs/vertebra-postgres/src/python_pool.rs::SyncPostgresPool"
    title: "PostgreSQL sync and async connection pool PyO3 bindings"
  - id: pg-pyi
    resource: "repo:src/py/vertebra/_postgres.pyi"
    title: "Type stubs for vertebra._postgres native module"
tags:
  - rust
  - postgres
  - pool
  - stubs
---

# Task ch03:t08: Expose direct wire encoding, raw JSON mode, and `fetch_structs` on Postgres pools and `_postgres.pyi`

## Objective & Scope Boundary

Forward the new PostgreSQL single-call wire-encoding, raw-JSON, and struct-hydration methods on `SyncPostgresPool` and `AsyncPostgresPool` (so pooled autocommit queries execute without separate lease/release round trips), and bring `src/py/vertebra/_postgres.pyi` into full `stubtest` parity[^pg-pool][^pg-pyi].

In scope:
- Adding `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, `fetch_structs`, and `json_decode_mode="decode"` on `fetch_rows` on `SyncPostgresPool` and `AsyncPostgresPool` in `src/rs/vertebra-postgres/src/python_pool.rs`.
- Updating `src/py/vertebra/_postgres.pyi` for `SyncPostgresClient`, `AsyncPostgresClient`, `SyncPostgresPool`, and `AsyncPostgresPool`.
- Unit tests in `src/py/tests/unit/db/adapters/postgres/test_pools.py` verifying pool method signatures and validation errors.

Out of scope:
- High-level Python `SyncPostgreSQLDriver` / `AsyncPostgreSQLDriver` methods (owned by `ch03:t09`).

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/python_pool.rs:240-440`: `SyncPostgresPool` single-call `fetch_rows`, and `execute_dml`.
- `src/rs/vertebra-postgres/src/python_pool.rs:620-820`: `AsyncPostgresPool` single-call methods and Tokio checkout-execute-return lifecycle.
- `src/py/vertebra/_postgres.pyi:1-220`: existing client and pool type stubs.
- `src/py/tests/unit/db/adapters/postgres/test_pools.py:1-120`: pool unit tests.

## Symbol & Signature Contracts

### `src/rs/vertebra-postgres/src/python_pool.rs`

Add matching single-call methods on both `SyncPostgresPool` and `AsyncPostgresPool`:
- `fetch_rows(self, sql: str, params=None, *, json_decode_mode: str = "decode")`
- `fetch_json_bytes(self, sql: str, params=None, *, status: int = 200) -> RawJsonResponse`
- `fetch_msgpack_bytes(self, sql: str, params=None, *, status: int = 200) -> RawMsgPackResponse`
- `fetch_raw_json_value(self, sql: str, params=None, *, status: int = 200) -> RawJsonResponse | None`
- `fetch_structs(self, sql: str, params, schema_type, *, json_decode_mode: str = "decode") -> list[Any]`

On `SyncPostgresPool`, checkout, query execution, `encode_pg_result`, and pool return all occur inside a single `py.detach` section. On `AsyncPostgresPool`, checkout, query execution, `encode_pg_result`, and pool return all occur inside the Tokio task before resolving the Python future.

### `src/py/vertebra/_postgres.pyi`

Import `RawJsonResponse`, `RawMsgPackResponse` from `vertebra._vertebra` and `TypeVar` / PEP 695 generic `def fetch_structs[T](self, sql: str, params: Sequence[Any] | None, schema_type: type[T], *, json_decode_mode: Literal["decode", "raw"] = "decode") -> list[T]: ...` on all four classes (`SyncPostgresClient`, `AsyncPostgresClient`, `SyncPostgresPool`, `AsyncPostgresPool`).

## Edge Cases & Error Semantics

- **Connection eviction on transport error**: Preserve existing pool eviction semantics when a query fails during single-call `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, or `fetch_structs`.
- **Validation before pool checkout**: Reject invalid `json_decode_mode` or out-of-range `status` before acquiring a pooled connection.
- **Stubtest parity**: `python -m mypy.stubtest vertebra._postgres` must pass with zero new allowlist entries.

## Public-Seam Test Blueprint

- `src/py/tests/unit/db/adapters/postgres/test_pools.py`:
  - Verify `SyncPostgresPool` and `AsyncPostgresPool` expose `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, and `fetch_structs`, and validate `json_decode_mode` and `status` eagerly before pool checkout.

Coordinate client, pool, stub and Python adapter acceptance in one build per engine. Implement the client methods first, then verify all layers with the same binary.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-postgres --all-targets -- -D warnings
make dev-ext EXT=postgres
uv run --no-sync python -m mypy.stubtest vertebra._postgres
uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_pools.py -q --tb=short
```

## Acceptance Criteria

- [ ] `SyncPostgresPool` and `AsyncPostgresPool` execute single-call wire-encoding and struct-hydration queries without separate lease/release hops.
- [ ] `src/py/vertebra/_postgres.pyi` passes `stubtest` with full type signatures for all new methods.
- [ ] `cargo clippy -D warnings` and `test_pools.py` pass.

## Notes & Discoveries

- Match the exact parameter names and defaults between `#[pyo3(signature = ...)]` in `sync_client.rs`, `async_client.rs`, `python_pool.rs`, and `_postgres.pyi` so `stubtest` reports zero signature drift.
