---
type: Task
id: "ch03:t04"
chapter_id: ch03-rust-db-resp-storage-bundler
title: "Adopt R4 cursor macros and PyList hydration across SQL cursors"
description: "Migrate SQL cursor modules onto vertebra_db::py_cursor declarative delegation macros (saving 1.0k-1.8k prod LOC), adopt zero-clone StructHydrationPlan in Postgres, and add opt-in PyList column-name paths while preserving default tuple[str, ...] contracts."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch03:t01"
read_set:
  - src/rs/vertebra-postgres/src/cursor.rs
  - src/rs/vertebra-sqlite/src/cursor.rs
  - src/rs/vertebra-duckdb/src/cursor.rs
  - src/rs/vertebra-mysql/src/cursor.rs
  - src/rs/vertebra-mssql/src/cursor.rs
  - src/rs/vertebra-oracle/src/cursor/mod.rs
  - src/rs/vertebra-oracle/src/cursor/sync.rs
  - src/rs/vertebra-oracle/src/cursor/asynch.rs
  - src/rs/vertebra-db2/src/cursor.rs
  - src/rs/vertebra-sybase/src/cursor_common.rs
  - src/rs/vertebra-sybase/src/cursor_sync.rs
  - src/rs/vertebra-sybase/src/cursor_async.rs
  - src/rs/vertebra-bigquery/src/cursor.rs
  - src/rs/vertebra-spanner/src/cursor.rs
  - src/rs/vertebra-databricks/src/cursor.rs
  - src/rs/vertebra-databricks/src/async_cursor.rs
files:
  - src/rs/vertebra-postgres/src/cursor.rs
  - src/rs/vertebra-sqlite/src/cursor.rs
  - src/rs/vertebra-duckdb/src/cursor.rs
  - src/rs/vertebra-mysql/src/cursor.rs
  - src/rs/vertebra-mssql/src/cursor.rs
  - src/rs/vertebra-oracle/src/cursor/mod.rs
  - src/rs/vertebra-oracle/src/cursor/sync.rs
  - src/rs/vertebra-oracle/src/cursor/asynch.rs
  - src/rs/vertebra-db2/src/cursor.rs
  - src/rs/vertebra-sybase/src/cursor_common.rs
  - src/rs/vertebra-sybase/src/cursor_sync.rs
  - src/rs/vertebra-sybase/src/cursor_async.rs
  - src/rs/vertebra-bigquery/src/cursor.rs
  - src/rs/vertebra-spanner/src/cursor.rs
  - src/rs/vertebra-databricks/src/cursor.rs
  - src/rs/vertebra-databricks/src/async_cursor.rs
tests:
  - src/rs/vertebra-postgres/tests/result_contract.rs
  - src/rs/vertebra-oracle/src/cursor/tests.rs
estimated_loc: 1500
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:55:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: sqlspec-audit
    resource: ../../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md
    title: "R4 cursor delegation macro and PyList column names audit"
  - id: rs-db-cursor
    resource: repo:src/rs/vertebra-db/src/py_cursor.rs::StructHydrationPlan
    title: "Shared BufferedCursorState and StructHydrationPlan"
  - id: rs-pg-cursor
    resource: repo:src/rs/vertebra-postgres/src/cursor.rs
    title: "Postgres rows_to_python_structs and rows_and_names_with_mode"
  - id: rs-duckdb-cursor
    resource: repo:src/rs/vertebra-duckdb/src/cursor.rs
    title: "DuckDB names_to_py_tuple and cursor bindings"
tags:
  - rust
  - database
  - pyo3
  - cursor
  - debloat
---

# Adopt R4 cursor macros and PyList hydration across SQL cursors

## Objective & Scope Boundary

1. **R4 (`-1,000` to `-1,800` prod LOC)**: Adopt `vertebra_db::py_cursor::{impl_sync_buffered_cursor_methods!, impl_async_buffered_cursor_methods!}`[^rs-db-cursor] across the SQL cursor modules (`postgres`, `sqlite`, `duckdb`, `mysql`, `mssql`, `oracle`, `db2`, `sybase`, `bigquery`, `spanner`, `databricks`)[^sqlspec-audit].
2. **Postgres & DuckDB cursor hot paths (non-breaking column names)**:
   - In `src/rs/vertebra-postgres/src/cursor.rs::rows_to_python_structs`[^rs-pg-cursor], pass `&[&str]` (or `&[Column]` implementing `AsRef<str>`) directly to cached `vertebra_db::py_cursor::rows_to_structs` without cloning `Vec<String>`.
   - Preserve `tuple[str, ...]` return types on existing public `rows_and_names` / `fetch_rows` contracts (keeping `names_to_py_tuple` for default `list_names=False`), and expose opt-in `list_names: bool = False` (or `rows_and_names_list`) returning `PyList` via `vertebra_db::py_cursor::names_to_py_list` in `src/rs/vertebra-postgres/src/cursor.rs::rows_and_names_with_mode` and `src/rs/vertebra-duckdb/src/cursor.rs`[^rs-duckdb-cursor] for SQLSpec (`ch05`).

Out of scope: client `fetch_*` methods (`t05`) and broker modules (`t02`).

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/cursor.rs` — `rows_to_python_structs`, `rows_and_names_with_mode`, and PEP 249 `#[pymethods]`.
- `src/rs/vertebra-duckdb/src/cursor.rs` — `names_to_py_tuple` and cursor delegation.
- `src/rs/vertebra-{sqlite,mysql,mssql,db2,bigquery,spanner}/src/cursor.rs`, `src/rs/vertebra-oracle/src/cursor/{mod,sync,asynch}.rs`, `src/rs/vertebra-sybase/src/cursor_{common,sync,async}.rs`, `src/rs/vertebra-databricks/src/{cursor,async_cursor}.rs` — `BufferedCursorState` wrappers.

## Contracts & Edge Cases

- Generated `#[pymethods]` must preserve exact PEP 249 signatures, defaults (`fetchmany(size=None)`), property getters/setters (`arraysize`), context managers (`__enter__`/`__exit__`, `__aenter__`/`__aexit__`), and exception types (`InterfaceError` on closed/busy cursors, `ProgrammingError` on invalid `arraysize` or negative `fetchmany`).
- Default `rows_and_names` / `rows_and_names_with_mode` (`list_names=False`) and `names_to_py_tuple` keep returning `tuple[str, ...]` so `db/adapters/{postgres,duckdb,sqlite}/_native.pyi` and existing tests never break; when opt-in `list_names=True` (or `rows_and_names_list`) is selected, return `(list[tuple], list[str])` via `names_to_py_list` so upstream mypyc `SQLResult.create_cached_select` skips `list(names)` conversion.
- Preserve async `BufferedExecutingGuard` non-attaching drop behavior and crate-specific `execute`/`executemany` hooks.

## Test Matrix

| Case | Target | Assertion |
|---|---|---|
| Postgres cursor hydration & opt-in `PyList` names | `vertebra-postgres/tests/result_contract.rs`, `cursor` unit tests | Default `rows_and_names` returns `tuple[str, ...]`; opt-in `list_names=True` / `rows_and_names_list` returns `list[str]`; repeated `rows_to_python_structs` hits cached plan with zero column `String` clones |
| Oracle sync/async cursor PEP 249 parity | `vertebra-oracle/src/cursor/tests.rs` | `fetchone`, `fetchmany`, `fetchall`, `arraysize`, and busy-cursor guards pass via R4 macros |
| Cross-crate compilation & macro parity | `cargo clippy` + `--lib` tests across migrated crates | Zero warnings and zero signature regressions across all 11 cursor families |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-postgres -p vertebra-sqlite -p vertebra-duckdb -p vertebra-oracle -p vertebra-sybase --lib -- -D warnings && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test result_contract -- --quiet && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-oracle cursor --lib -- --quiet
```

## Acceptance Criteria

1. SQL cursor modules delegate shared PEP 249 methods through `vertebra-db` R4 macros with 1,000–1,800 prod LOC removed.
2. `src/rs/vertebra-postgres/src/cursor.rs` and `src/rs/vertebra-duckdb/src/cursor.rs` preserve default `tuple[str, ...]` column names, expose opt-in `PyList` column names for SQLSpec, and eliminate per-query column `Vec<String>` clones on struct hydration.
3. Scoped Clippy and cursor contract tests pass with zero warnings.

[^sqlspec-audit]: `../../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md`
[^rs-db-cursor]: `src/rs/vertebra-db/src/py_cursor.rs::StructHydrationPlan`
[^rs-pg-cursor]: `src/rs/vertebra-postgres/src/cursor.rs`
[^rs-duckdb-cursor]: `src/rs/vertebra-duckdb/src/cursor.rs`
