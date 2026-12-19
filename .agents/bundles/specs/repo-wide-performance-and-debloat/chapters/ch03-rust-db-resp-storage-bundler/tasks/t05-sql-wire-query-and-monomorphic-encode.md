---
type: Task
id: "ch03:t05"
chapter_id: ch03-rust-db-resp-storage-bundler
title: "Adopt monomorphized wire encoding and hoisted WireQuery across SQL crates"
description: "Migrate postgres, sqlite (including value.rs), and duckdb onto monomorphized RowWireEncoder + hoisted WireQuery, enable native WireQuery projections across the 8 remaining Rust SQL crates with in-place .pyi stub updates, migrate Oracle client/py.rs Arrow SHM, and expose opt-in list_names preserving default tuple[str, ...] fetch_rows."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch03:t01"
  - "ch03:t04"
read_set:
  - src/rs/vertebra-postgres/src/wire_encode.rs
  - src/rs/vertebra-postgres/src/python_pool.rs
  - src/rs/vertebra-postgres/src/sync_client.rs
  - src/rs/vertebra-postgres/src/async_client.rs
  - src/rs/vertebra-sqlite/src/client.rs
  - src/rs/vertebra-sqlite/src/value.rs
  - src/rs/vertebra-duckdb/src/client.rs
  - src/rs/vertebra-duckdb/src/wire_encode.rs
  - src/rs/vertebra-mysql/src/client.rs
  - src/rs/vertebra-mssql/src/py_client.rs
  - src/rs/vertebra-oracle/src/client/py.rs
  - src/rs/vertebra-oracle/src/pool.rs
  - src/rs/vertebra-db2/src/py_common.rs
  - src/rs/vertebra-db2/src/sync_client.rs
  - src/rs/vertebra-db2/src/async_client.rs
  - src/rs/vertebra-db2/src/sync_pool.rs
  - src/rs/vertebra-db2/src/async_pool.rs
  - src/rs/vertebra-sybase/src/py_sync.rs
  - src/rs/vertebra-sybase/src/py_async.rs
  - src/rs/vertebra-bigquery/src/client.rs
  - src/rs/vertebra-bigquery/src/lib.rs
  - src/rs/vertebra-spanner/src/py_client.rs
  - src/rs/vertebra-databricks/src/sync_client.rs
  - src/rs/vertebra-databricks/src/async_client.rs
  - src/py/vertebra/db/adapters/mysql/_native.pyi
  - src/py/vertebra/db/adapters/mssql/_native.pyi
  - src/py/vertebra/db/adapters/oracle/_native.pyi
  - src/py/vertebra/db/adapters/db2/_native.pyi
  - src/py/vertebra/db/adapters/sybase/_native.pyi
  - src/py/vertebra/db/adapters/bigquery/_native.pyi
  - src/py/vertebra/db/adapters/spanner/_native.pyi
  - src/py/vertebra/db/adapters/databricks/_native.pyi
  - src/py/vertebra/db/adapters/postgres/_native.pyi
  - src/py/vertebra/db/adapters/sqlite/_native.pyi
  - src/py/vertebra/db/adapters/duckdb/_native.pyi
files:
  - src/rs/vertebra-postgres/src/wire_encode.rs
  - src/rs/vertebra-postgres/src/python_pool.rs
  - src/rs/vertebra-postgres/src/sync_client.rs
  - src/rs/vertebra-postgres/src/async_client.rs
  - src/rs/vertebra-sqlite/src/client.rs
  - src/rs/vertebra-sqlite/src/value.rs
  - src/rs/vertebra-duckdb/src/client.rs
  - src/rs/vertebra-duckdb/src/wire_encode.rs
  - src/rs/vertebra-mysql/src/client.rs
  - src/rs/vertebra-mssql/src/py_client.rs
  - src/rs/vertebra-oracle/src/client/py.rs
  - src/rs/vertebra-oracle/src/pool.rs
  - src/rs/vertebra-db2/src/py_common.rs
  - src/rs/vertebra-db2/src/sync_client.rs
  - src/rs/vertebra-db2/src/async_client.rs
  - src/rs/vertebra-db2/src/sync_pool.rs
  - src/rs/vertebra-db2/src/async_pool.rs
  - src/rs/vertebra-sybase/src/py_sync.rs
  - src/rs/vertebra-sybase/src/py_async.rs
  - src/rs/vertebra-bigquery/src/client.rs
  - src/rs/vertebra-bigquery/src/lib.rs
  - src/rs/vertebra-spanner/src/py_client.rs
  - src/rs/vertebra-databricks/src/sync_client.rs
  - src/rs/vertebra-databricks/src/async_client.rs
  - src/py/vertebra/db/adapters/mysql/_native.pyi
  - src/py/vertebra/db/adapters/mssql/_native.pyi
  - src/py/vertebra/db/adapters/oracle/_native.pyi
  - src/py/vertebra/db/adapters/db2/_native.pyi
  - src/py/vertebra/db/adapters/sybase/_native.pyi
  - src/py/vertebra/db/adapters/bigquery/_native.pyi
  - src/py/vertebra/db/adapters/spanner/_native.pyi
  - src/py/vertebra/db/adapters/databricks/_native.pyi
  - src/py/vertebra/db/adapters/postgres/_native.pyi
  - src/py/vertebra/db/adapters/sqlite/_native.pyi
  - src/py/vertebra/db/adapters/duckdb/_native.pyi
tests:
  - src/rs/vertebra-sqlite/tests/sqlite_client.rs
  - src/rs/vertebra-mysql/tests/wire_conformance.rs
  - src/rs/vertebra-mssql/tests/tds_wire_loopback.rs
  - src/rs/vertebra-db2/tests/drda_replay.rs
  - src/rs/vertebra-sybase/tests/loopback_wire/query_cancel.rs
  - src/rs/vertebra-databricks/tests/databricks_client_tests.rs
  - src/rs/vertebra-postgres/tests/query_protocol.rs
estimated_loc: 1400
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
    title: "Monomorphic wire_encode and hoisted WireQuery audit"
  - id: rs-pg-wire
    resource: repo:src/rs/vertebra-postgres/src/wire_encode.rs
    title: "Postgres RowWireEncoder cloning column_names Vec"
  - id: rs-sqlite-client
    resource: repo:src/rs/vertebra-sqlite/src/client.rs
    title: "SQLite local WireQuery enum and names_to_py_tuple"
  - id: rs-duckdb-client
    resource: repo:src/rs/vertebra-duckdb/src/client.rs
    title: "DuckDB local WireQuery enum and point_outcome_to_row"
tags:
  - rust
  - database
  - wire-encode
  - performance
---

# Adopt monomorphized wire encoding and hoisted WireQuery across SQL crates

## Objective & Scope Boundary

1. Migrate `src/rs/vertebra-postgres/src/wire_encode.rs`[^rs-pg-wire], `src/rs/vertebra-sqlite/src/{client,value}.rs`[^rs-sqlite-client] (updating `SqliteRowsWireEncoder` in `value.rs`), and `src/rs/vertebra-duckdb/src/{client,wire_encode}.rs`[^rs-duckdb-client] onto monomorphized `RowWireEncoder::encode_row_into` (eliminating Postgres's per-query `column_names: Vec<String>` clone via `column_count`/`column_name`) and replace duplicate `WireQuery` enums with `vertebra_db::wire_encode::WireQuery`.
2. Migrate `src/rs/vertebra-oracle/src/client/py.rs::build_py_arrow_cursor` Arrow SHM handoff onto `vertebra_db::arrow_shm` / `construct_py_arrow_cursor` (complementing `ch03:t03`'s `arrow.rs` scope without write-set overlap).
3. Wire monomorphized `RowWireEncoder` adapters and native `WireQuery` projections (`fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`) across the remaining 8 Rust SQL crates (`mysql`, `mssql`, `oracle`, `db2`, `sybase`, `bigquery`, `spanner`, `databricks`)[^sqlspec-audit]. DataFusion's 9th SQL engine path runs through `src/rs/vertebra-py/src/db/arrow_wire.rs` in `ch02`/`ch05`.
4. **Non-breaking `fetch_rows` column names**: Preserve `tuple[str, ...]` on existing public `fetch_rows` signatures across all native crates (do not break `db/adapters/{sqlite,duckdb,postgres,db2,sybase,oracle}/_native.pyi` or `sqlite/test_cursor.py`). Expose an opt-in `list_names: bool = False` keyword flag (or dedicated `fetch_rows_list_names` method) returning `PyList` via `vertebra_db::py_cursor::names_to_py_list` for SQLSpec (`ch05`) on crates whose `fetch_rows` returns column names, excluding `databricks` (`src/py/vertebra/db/adapters/databricks/_native.pyi::fetch_rows` returns rows only).
5. **In-place companion `.pyi` method updates**: Update method declarations (`fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, plus opt-in `list_names` / `fetch_rows_list_names` where applicable) in place across the 8 companion `.pyi` stubs (`src/py/vertebra/db/adapters/{mysql,mssql,oracle,db2,sybase,bigquery,spanner,databricks}/_native.pyi`) and `db/adapters/{postgres,sqlite,duckdb}/_native.pyi` (without moving or renaming any `.pyi` file) and verify with targeted `mypy.stubtest`.

Out of scope: moving/renaming `.pyi` files or modifying `module-name` values owned by `refactor/relocate-native-extensions-and-pyprojects`, or editing cursor modules (`ch03:t04`).

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/{wire_encode,python_pool,sync_client,async_client}.rs`, `src/rs/vertebra-sqlite/src/{client,value}.rs`, `src/rs/vertebra-duckdb/src/{client,wire_encode}.rs` — existing `WireQuery`, `SqliteRowsWireEncoder`, `RowWireEncoder`, and Postgres client/pool `#[pymethods]` delegating to `ch03:t04`'s `cursor.rs` helpers.
- `src/rs/vertebra-mysql/src/client.rs`, `src/rs/vertebra-bigquery/src/{client,lib}.rs`, `src/rs/vertebra-{mssql,spanner}/src/py_client.rs`, `src/rs/vertebra-oracle/src/{client/py,pool}.rs`, `src/rs/vertebra-db2/src/{py_common,sync_client,async_client,sync_pool,async_pool}.rs`, `src/rs/vertebra-sybase/src/{py_sync,py_async}.rs`, `src/rs/vertebra-databricks/src/{sync_client,async_client}.rs` — native result types, Oracle SHM cursor builder, and client `#[pymethods]` (including `SyncBigQueryClient`/`AsyncBigQueryClient` in `vertebra-bigquery/src/lib.rs`).
- `src/py/vertebra/db/adapters/{mysql,mssql,oracle,db2,sybase,bigquery,spanner,databricks,postgres,sqlite,duckdb}/_native.pyi` — existing public `fetch_rows` and wire-projection stub signatures.

## Contracts & Edge Cases

- Every `fetch_json_bytes`, `fetch_msgpack_bytes`, and `fetch_raw_json_value` entrypoint validates `status` via `vertebra_db::py_async::raw_status` before executing SQL and delivers `RawJsonResponse` / `RawMsgPackResponse` via `WireResult::into_response`.
- `fetch_json_bytes` / `fetch_msgpack_bytes` on non-row-returning DML emit empty JSON `[]` / MsgPack `0x90` with accurate `row_count` (ADR-010 invariant); `fetch_raw_json_value` returns `None` only when zero rows exist and literal `null` for SQL `NULL`.
- Default `fetch_rows(..., list_names=False)` continues returning `tuple[str, ...]` column names across every column-name-returning crate (`sqlite`, `duckdb`, `postgres`, `db2`, `sybase`, `oracle`, and peers), while `list_names=True` (or `fetch_rows_list_names`) returns `list[str]` via `vertebra_db::py_cursor::names_to_py_list`; `src/rs/vertebra-duckdb/src/client.rs::point_outcome_to_row` preserves its default tuple contract while supporting opt-in `PyList` names; `vertebra-databricks` keeps its rows-only `fetch_rows` contract unchanged.
- Non-finite floats fail closed on JSON encoding and succeed on MessagePack encoding across every crate.
- Companion `.pyi` edits strictly add/update method signatures in place (at current or post-rebase paths) with zero file moves or renames.

## Test Matrix

| Case | Target | Assertion |
|---|---|---|
| SQLite & DuckDB `WireQuery` + non-breaking `list_names` | `vertebra-sqlite/tests/sqlite_client.rs`, `vertebra-duckdb` unit tests | Default `fetch_rows` returns `tuple[str, ...]`; opt-in `list_names=True` / `fetch_rows_list_names` returns `list[str]`; `fetch_json_bytes`/`fetch_msgpack_bytes`/`fetch_raw_json_value` match prior output and status validation |
| Postgres monomorphic wire encoding | `vertebra-postgres/src/wire_encode.rs` unit tests, `query_protocol.rs` | Zero `column_names` clone; JSON, MsgPack, and raw-JSON edge cases pass |
| 8 SQL crate wire encoders & Oracle SHM cursor | `wire_conformance.rs`, `tds_wire_loopback.rs`, `drda_replay.rs`, `databricks_client_tests.rs`, crate `--lib` tests | Each engine's `RowWireEncoder` encodes null, numeric, string, binary, temporal, decimal, and JSON values to valid JSON and MsgPack bytes; Oracle `client/py.rs` Arrow SHM handoff passes |
| Companion `.pyi` stub parity | `mypy.stubtest` | Updated `.pyi` declarations pass `mypy.stubtest` for rebuilt companion modules without breaking default `fetch_rows` typing |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-postgres -p vertebra-sqlite -p vertebra-duckdb -p vertebra-mysql -p vertebra-mssql -p vertebra-oracle -p vertebra-db2 -p vertebra-sybase -p vertebra-bigquery -p vertebra-spanner -p vertebra-databricks --lib -- -D warnings && \
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sqlite --test sqlite_client -- --quiet && \
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres wire_encode --lib -- --quiet && \
for ext in sqlite duckdb postgres mysql mssql oracle db2 sybase bigquery spanner databricks; do make dev-ext EXT="$ext"; done && \
uv run --no-sync python -m mypy.stubtest vertebra.db.adapters.sqlite._native vertebra.db.adapters.duckdb._native vertebra.db.adapters.postgres._native vertebra.db.adapters.mysql._native vertebra.db.adapters.mssql._native vertebra.db.adapters.oracle._native vertebra.db.adapters.db2._native vertebra.db.adapters.sybase._native vertebra.db.adapters.bigquery._native vertebra.db.adapters.spanner._native vertebra.db.adapters.databricks._native
```

## Acceptance Criteria

1. `vertebra-sqlite` (including `src/rs/vertebra-sqlite/src/value.rs`) and `vertebra-duckdb` have zero local `WireQuery` enum duplicates, preserve default `tuple[str, ...]` `fetch_rows` returns, and expose opt-in `PyList` column names for SQLSpec.
2. `src/rs/vertebra-postgres/src/wire_encode.rs` encodes via monomorphized `encode_row_into` without cloning `Vec<String>` column names, and `src/rs/vertebra-oracle/src/client/py.rs` delegates Arrow SHM handoff to `vertebra-db`.
3. All 8 remaining Rust SQL crates implement monomorphized `RowWireEncoder` + hoisted `WireQuery` projections (keeping `databricks` `fetch_rows` rows-only), with matching in-place `.pyi` stub declarations passing targeted `mypy.stubtest`.

[^sqlspec-audit]: `../../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md`
[^rs-pg-wire]: `src/rs/vertebra-postgres/src/wire_encode.rs`
[^rs-sqlite-client]: `src/rs/vertebra-sqlite/src/client.rs`
[^rs-duckdb-client]: `src/rs/vertebra-duckdb/src/client.rs`
