---
type: Task
id: "ch09-rust-drivers:t12"
chapter_id: ch09-rust-drivers
title: "Share ExecutingGuard and lock_state through vertebra-db"
description: "Share lock_state and two identical ExecutingGuard pairs (MySQL and Oracle non-attaching, BigQuery and Spanner attaching) through vertebra-db py_cursor; DuckDB and SQLite keep local guards."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t11"
read_set:
  - "src/rs/vertebra-db/src/py_cursor.rs::BufferedCursorState"
  - "src/rs/vertebra-bigquery/src/cursor.rs"
  - "src/rs/vertebra-spanner/src/cursor.rs"
  - "src/rs/vertebra-duckdb/src/cursor.rs"
  - "src/rs/vertebra-mysql/src/cursor.rs"
  - "src/rs/vertebra-oracle/src/cursor.rs"
  - "src/rs/vertebra-sqlite/src/py_client.rs"
files:
  - "src/rs/vertebra-db/src/py_cursor.rs"
  - "src/rs/vertebra-bigquery/src/cursor.rs"
  - "src/rs/vertebra-spanner/src/cursor.rs"
  - "src/rs/vertebra-duckdb/src/cursor.rs"
  - "src/rs/vertebra-mysql/src/cursor.rs"
  - "src/rs/vertebra-oracle/src/cursor.rs"
  - "src/py/tests/unit/db/test_mysql_driver.py"
tests:
  - "src/py/tests/unit/db/test_bigquery.py"
  - "src/py/tests/unit/db/test_spanner.py"
  - "src/py/tests/unit/db/test_duckdb_driver.py"
  - "src/py/tests/unit/db/test_mysql_driver.py"
estimated_loc: 230
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 67416efb
last_verified_commit: 19dc7258
verification_evidence: "lock_state + BufferedExecutingGuard + AttachingExecutingGuard + 3 py_cursor tests"
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Parent cleanup specification and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md
    title: "Scout audit: Rust Driver Crates"
  - id: ffi-gil
    resource: .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
    title: "PyO3 FFI and GIL discipline"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md
    title: "Chapter contracts, keep list, and invariants"
tags:
  - pyo3
  - cursor
  - duplication
---

# Share ExecutingGuard and lock_state through vertebra-db

## Objective & Scope Boundary

`ExecutingGuard` exists six times and `lock_state` three times (finding 10) [^scout]. The six guards come in three shapes, and only two pairs are identical, so this task shares two pairs and leaves two guards local. Class `equivalent`.

| Crate | State type | Lock | `Drop` | Extra methods | Outcome |
| --- | --- | --- | --- | --- | --- |
| MySQL, Oracle | `vertebra_db::py_cursor::BufferedCursorState` | `std::sync::Mutex` | clears without the GIL | `try_acquire`, `settle_with` (clears on `Err`), `clear_and_settle` | One shared non-attaching guard in `vertebra-db`. |
| BigQuery, Spanner | crate-local `CursorState` | `std::sync::Mutex` | clears under `Python::attach` | `settle_with` returning `R` | One shared generic guard in `vertebra-db`. |
| DuckDB | crate-local `CursorState` | `std::sync::Mutex` | clears without the GIL | `settle_with` returning `()` | Stays local; uses the shared `lock_state`. |
| SQLite | crate-local `CursorState` | `parking_lot::Mutex` | clears without the GIL; `settled` is `Arc<AtomicBool>` | `settle_with` | Stays local. |

Tokio worker threads never call `Python::attach` [^ffi-gil]. MySQL guards travel through Tokio futures as `(rs, guard)` tuples, so the MySQL, Oracle, DuckDB, and SQLite guards keep a `Drop` that does not attach.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_cursor.rs::BufferedCursorState`
- `src/rs/vertebra-bigquery/src/cursor.rs` and `src/rs/vertebra-spanner/src/cursor.rs` (`ExecutingGuard`, `lock_state`)
- `src/rs/vertebra-mysql/src/cursor.rs` and `src/rs/vertebra-oracle/src/cursor.rs` (`ExecutingGuard` and its `(rs, guard)` future plumbing)
- `src/rs/vertebra-duckdb/src/cursor.rs` (`lock_state`)
- `src/rs/vertebra-sqlite/src/py_client.rs` (`ExecutingGuard`, read only for the comparison)

## Contracts & Edge Cases

- Add `pub fn lock_state<S>(state: &Mutex<S>) -> MutexGuard<'_, S>` to `py_cursor.rs` with `unwrap_or_else(PoisonError::into_inner)`. BigQuery, Spanner, and DuckDB delete their local copies and call it.
- Add `pub struct BufferedExecutingGuard` to `py_cursor.rs`: the MySQL body moved verbatim (`state: Arc<Mutex<BufferedCursorState>>`, `executing: Arc<AtomicBool>`, `settled: bool`, `try_acquire`, `settle_with`, `clear_and_settle`, and a `Drop` that locks, clears, and resets `executing` without `Python::attach`). MySQL and Oracle delete their guards and use it.
- Add `pub trait CursorResultState { fn clear_result(&mut self); }` and `pub struct AttachingExecutingGuard<S: CursorResultState>` to `py_cursor.rs`: the BigQuery body moved verbatim (`settle_with<R>` and a `Drop` that clears under `Python::attach` when unsettled, then resets `executing`). BigQuery and Spanner implement the trait for their `CursorState`, delete their guards, and use it. The doc comment on `AttachingExecutingGuard` states that it attaches in `Drop` and must not be used by a guard that can drop on a Tokio worker thread.
- DuckDB and SQLite keep their local `ExecutingGuard`. Do not move them onto either shared guard.
- `Ordering` arguments, the order "clear, then release `executing`", and the clear-on-`Err` rule in `settle_with` stay byte-identical to today's bodies.
- `py_cursor.rs` stays under the `pyo3` feature and imports no Arrow type.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Execute then error | per-driver cursor tests | Result cleared, `executing` reset. |
| Concurrent execute | existing busy-cursor tests | Same error. |
| Aborted async execute | MySQL cursor `execute` awaited in an `asyncio` task that is cancelled before the server replies, then a second `execute` on the same cursor | Second `execute` succeeds; no "already executing" error and no hang. |
| Redis build | `cargo check -p vertebra-redis` | No Arrow crate compiled. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-db --features pyo3 --quiet
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-bigquery -p vertebra-spanner -p vertebra-duckdb -p vertebra-mysql -p vertebra-oracle --all-targets --quiet
uv run --no-sync pytest src/py/tests/unit/db/test_bigquery.py src/py/tests/unit/db/test_spanner.py src/py/tests/unit/db/test_duckdb_driver.py src/py/tests/unit/db/test_mysql_driver.py -q --tb=short
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- `vertebra-db/src/py_cursor.rs` holds `lock_state`, `BufferedExecutingGuard`, `CursorResultState`, and `AttachingExecutingGuard`.
- `git grep -n "struct ExecutingGuard" -- src/rs` returns only `vertebra-duckdb/src/cursor.rs` and `vertebra-sqlite/src/py_client.rs`.
- `git grep -n "Python::attach" -- src/rs/vertebra-mysql/src/cursor.rs src/rs/vertebra-oracle/src/cursor.rs src/rs/vertebra-db/src/py_cursor.rs` shows no new call inside a `Drop` impl except `AttachingExecutingGuard`.
- `make dev-ext` and stubtest pass for the five touched extensions.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
[^ffi-gil]: `.agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md` — PyO3 FFI and GIL discipline.
