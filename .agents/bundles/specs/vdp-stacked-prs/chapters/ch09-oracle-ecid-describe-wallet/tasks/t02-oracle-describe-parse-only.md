---
type: Task
id: "ch09:t02"
chapter_id: ch09-oracle-ecid-describe-wallet
title: "Add DDL-safe parse-only Describe WorkerCommand and describe() APIs"
description: "Implement parse-only WorkerCommand::Describe using oracledb ensure_fully_parsed and out_metadata with strict local DDL/DML/PLSQL guards, char_length metadata on OracleColumn, and Rust plus Python sync/async describe() methods."
status: stable
state: completed
priority: P2
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch09:t01"
read_set:
  - crates/vertebra-oracle/src/types.rs
  - crates/vertebra-oracle/src/client/mod.rs
  - crates/vertebra-oracle/src/client/sql_facts.rs
  - crates/vertebra-oracle/src/client/worker/session.rs
  - crates/vertebra-oracle/src/client/worker/handle.rs
  - crates/vertebra-oracle/src/client/py.rs
  - crates/vertebra-oracle/src/lib.rs
  - crates/vertebra-oracle/src/client/worker/tests.rs
  - python/vertebra/db/adapters/oracle/_native.pyi
  - python/vertebra/db/adapters/oracle/driver.py
  - tests/unit/db/adapters/oracle/test_driver_core.py
  - tests/integration/db/test_oracle_native.py
files:
  - crates/vertebra-oracle/src/types.rs
  - crates/vertebra-oracle/src/client/sql_facts.rs
  - crates/vertebra-oracle/src/client/worker/session.rs
  - crates/vertebra-oracle/src/client/worker/handle.rs
  - crates/vertebra-oracle/src/client/py.rs
  - crates/vertebra-oracle/src/lib.rs
  - python/vertebra/db/adapters/oracle/_native.pyi
  - python/vertebra/db/adapters/oracle/driver.py
tests:
  - crates/vertebra-oracle/src/client/sql_facts.rs
  - crates/vertebra-oracle/src/client/worker/tests.rs
  - tests/unit/db/adapters/oracle/test_driver_core.py
  - tests/integration/db/test_oracle_native.py
estimated_loc: 280
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "9ffab3f05"
sources:
  - id: oracle-types
    resource: repo:crates/vertebra-oracle/src/types.rs::OracleColumn
    title: "OracleColumn metadata struct and from_metadata mapper"
  - id: oracle-sql-facts
    resource: repo:crates/vertebra-oracle/src/client/sql_facts.rs::statement_facts
    title: "Oracle SQL leading-comment stripping and statement classifier"
  - id: oracle-session
    resource: repo:crates/vertebra-oracle/src/client/worker/session.rs::WorkerSession
    title: "WorkerCommand and WorkerReply enums and command dispatcher"
  - id: oracle-handle
    resource: repo:crates/vertebra-oracle/src/client/worker/handle.rs::OracleWorkerHandle
    title: "Sync and async worker dispatch methods"
  - id: oracle-py-client
    resource: repo:crates/vertebra-oracle/src/client/py.rs::SyncOracleClient
    title: "PyO3 SyncOracleClient and AsyncOracleClient method bindings"
  - id: oracle-pyi
    resource: repo:python/vertebra/db/adapters/oracle/_native.pyi
    title: "Stub signatures checked by stubtest and pyright"
  - id: oracle-driver
    resource: repo:python/vertebra/db/adapters/oracle/driver.py::SyncOracleDriver
    title: "Python SyncOracleDriver and AsyncOracleDriver high-level API"
tags:
  - oracle
  - describe
  - metadata
  - sql-safety
---

# `ch09:t02` — Add DDL-Safe Parse-Only `Describe` `WorkerCommand` and `describe()` APIs

## Objective & Scope Boundary

Implement `#732` part 1 by adding a parse-only `Describe` command across the Oracle Rust worker, PyO3 clients, and Python drivers so callers can inspect output column descriptors (`name`, Oracle type, `precision`, `scale`, `char_length`, `nullable`) without executing or fetching rows.

Guard strictly against Oracle DDL execution side effects before calling `stmt.ensure_fully_parsed()`, because Oracle's server-side parse-describe round-trip executes DDL statements if passed unguarded.

Out of scope: ECID propagation (`ch09:t01`), `proxy_user`/`session_timezone`/wallet/TLS/`LONG`/`CLOB` conformance (`ch09:t03`).

## Bounded Read Manifest

- `crates/vertebra-oracle/src/types.rs` — `OracleColumn` struct, `#[pymethods]`, and `OracleColumn::from_metadata`.
- `crates/vertebra-oracle/src/client/sql_facts.rs` — `strip_leading_sql_comments`, `is_plsql_block`, `statement_facts`.
- `crates/vertebra-oracle/src/client/mod.rs` — re-exports of `WorkerCommand`, `WorkerReply`, and worker helpers.
- `crates/vertebra-oracle/src/client/worker/session.rs` — `WorkerCommand`, `WorkerReply`, `command_may_open_txn`, `handle_command`.
- `crates/vertebra-oracle/src/client/worker/handle.rs` — `dispatch_sync`, `dispatch_async`, `dispatch_async_raw`.
- `crates/vertebra-oracle/src/client/py.rs` — `SyncOracleClient` and `AsyncOracleClient` `#[pymethods]`.
- `crates/vertebra-oracle/src/lib.rs` — `worker_reply_to_outcome` match arms covering all `WorkerReply` variants.
- `python/vertebra/db/adapters/oracle/_native.pyi` — `OracleColumn`, `SyncOracleClient`, and `AsyncOracleClient` stubs.
- `python/vertebra/db/adapters/oracle/driver.py` — `SyncOracleDriver` and `AsyncOracleDriver` query/pool dispatch patterns.
- `tests/unit/db/adapters/oracle/test_driver_core.py` and `tests/integration/db/test_oracle_native.py` — unit and live Oracle test harnesses.

## Symbol & Signature Contracts

Reference `OracleColumn` and `WorkerCommand::Describe` contracts in [`../spec.md`](../spec.md):

1. **`OracleColumn` (`crates/vertebra-oracle/src/types.rs`)**:
   - Add `pub char_length: Option<usize>` (exposed via `#[pyo3(get)]` under `feature = "pyo3"`)[^oracle-types].
   - Update `OracleColumn::new` signature with trailing default `char_length=None` so existing positional/keyword callers stay compatible.
   - Update `OracleColumn::from_metadata(meta, lowercase_column_names)` to populate `char_length` from `oracledb::Metadata` character length (or `None` for non-character types).
2. **DDL Guard (`crates/vertebra-oracle/src/client/sql_facts.rs`)**:
   - `pub(crate) fn validate_describable_query_sql(sql: &str) -> Result<(), OracleError>` strips leading whitespace, `--` / `/* ... */` comments, and leading `(` tokens[^oracle-sql-facts]; accepts only statements starting with `SELECT` or `WITH` followed by a non-identifier boundary; rejects empty SQL, DDL, DML, and PL/SQL with `OracleError::Interface`.
3. **Worker Layer (`session.rs`, `handle.rs`, `lib.rs`)**:
   - Add `WorkerCommand::Describe { sql: String, lowercase_column_names: bool }` and `WorkerReply::Columns(Vec<OracleColumn>)`[^oracle-session].
   - `command_may_open_txn` returns `false` for `WorkerCommand::Describe { .. }`.
   - In `WorkerSession::handle_command`: call `validate_describable_query_sql(&sql)?` BEFORE `ensure_connected_and_flush_attrs()`, then prepare statement (`conn.prepare(&sql)`), invoke `stmt.ensure_fully_parsed()` (only after confirming non-DDL statement type if exposed on `Statement`), and map `stmt.out_metadata()` into `Vec<OracleColumn>` via `OracleColumn::from_metadata`.
   - Expose pure-Rust `OracleWorkerHandle::describe_sync(&self, sql: &str, lowercase_column_names: bool) -> Result<Vec<OracleColumn>, OracleError>` and `describe_async(&self, sql: &str, lowercase_column_names: bool) -> Result<Vec<OracleColumn>, OracleError>` so non-PyO3 Rust callers can call `describe` directly[^oracle-handle].
   - Handle `WorkerReply::Columns(_)` in `crates/vertebra-oracle/src/lib.rs::worker_reply_to_outcome`.
4. **PyO3 & Python Driver Surface (`client/py.rs`, `_native.pyi`, `driver.py`)**:
   - `SyncOracleClient::describe(sql: String, *, enable_lowercase_column_names: Option<bool> = None) -> PyResult<Py<PyTuple>>` returning `tuple[OracleColumn, ...]`[^oracle-py-client][^oracle-pyi].
   - `AsyncOracleClient::describe(sql: String, *, enable_lowercase_column_names: Option<bool> = None) -> PyResult<TaskAwaitable>` resolving to `tuple[OracleColumn, ...]`.
   - `SyncOracleDriver.describe(sql: str, *, enable_lowercase_column_names: bool | None = None) -> tuple[OracleColumn, ...]` and `AsyncOracleDriver.describe(...) -> Awaitable[tuple[OracleColumn, ...]]`, reusing a pinned transaction lease or borrowing/releasing a pooled client cleanly and respecting `self.config.driver_features.enable_lowercase_column_names` when `enable_lowercase_column_names` is `None`[^oracle-driver].

## Edge Cases & Error Semantics

| Case | Guard / Behavior | Error / Return |
| --- | --- | --- |
| DDL (`CREATE TABLE ...`, `DROP TABLE ...`, `ALTER SESSION ...`, `TRUNCATE ...`, `GRANT ...`) | Rejected in `validate_describable_query_sql` before `ensure_connected_and_flush_attrs` and before `ensure_fully_parsed` | `OracleError::Interface` -> Python `InterfaceError`; zero wire packets sent |
| Comment-prefixed DDL (`/* hint */ -- c\n DROP TABLE t`) | `strip_leading_sql_comments` runs before keyword check | `OracleError::Interface` -> Python `InterfaceError` |
| DML or PL/SQL (`INSERT`, `UPDATE`, `DELETE`, `MERGE`, `BEGIN ... END;`, `CALL ...`) | Rejected in `validate_describable_query_sql` | `OracleError::Interface` -> Python `InterfaceError` |
| Parenthesized or CTE query (`(SELECT 1 FROM dual)`, `WITH c AS (SELECT 1 FROM dual) SELECT * FROM c`) | Accepted after stripping comments and leading `(` | Returns `tuple[OracleColumn, ...]` with zero rows fetched |
| Query with bind placeholders (`SELECT id, name FROM t WHERE id = :1`) | Parse-only describe does not require bind values | Returns column descriptors for projected expressions |
| Invalid table or SQL syntax (`SELECT * FROM missing_tbl`) | `ensure_fully_parsed` returns server `ORA-00942` / `ORA-00900` | Mapped via `map_call_err` to `ProgrammingError` with `vendor_code` |
| Closed client or cancelled handle | `ensure_open()` and `break_handle.check_cancelled()` enforced | `InterfaceError` or `QueryCancelledError` |
| Pooled driver without active transaction | Borrows pooled client, invokes `describe`, releases (discarding on fatal transport error) | Leaves pool clean with zero rollback round-trips (`command_may_open_txn == false`) |

## Public-Seam Test Blueprint

1. **Rust SQL guard unit tests (`crates/vertebra-oracle/src/client/sql_facts.rs`)**: Verify `validate_describable_query_sql` accepts `SELECT`, `WITH`, comment-prefixed `SELECT`, and parenthesized `(SELECT ...)` while rejecting `CREATE`, `DROP`, `ALTER`, `TRUNCATE`, `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `BEGIN`, `DECLARE`, `CALL`, empty strings, and comment-masked DDL.
2. **Rust worker unit tests (`crates/vertebra-oracle/src/client/worker/tests.rs`)**: Verify `command_may_open_txn(&WorkerCommand::Describe { .. }) == false`, unconnected `describe_sync` rejects DDL locally without opening a socket, and `OracleColumn::new` preserves default `char_length = None`.
3. **Python unit tests (`tests/unit/db/adapters/oracle/test_driver_core.py`)**: Verify `SyncOracleDriver.describe()` and `AsyncOracleDriver.describe()` across standalone and pooled stubs, forwarding `enable_lowercase_column_names` defaults and explicit overrides and preserving `char_length` on `OracleColumn`.
4. **Live Oracle conformance test (`tests/integration/db/test_oracle_native.py`)**: Create a table with `NUMBER(10, 2) NOT NULL`, `VARCHAR2(40 CHAR)`, `CHAR(8)`, `DATE`, and nullable `CLOB`, call `describe()` on a `SELECT` with bind parameters (`WHERE id = :1`), assert exact `name`, `oracle_type`, `precision`, `scale`, `char_length`, `nullable`, and assert `describe("DROP TABLE ...")` raises `InterfaceError` without dropping the table.

## Verification

```bash
cargo test -p vertebra-oracle --lib && cargo check -p vertebra-oracle --no-default-features && cargo clippy -p vertebra-oracle --all-targets -- -D warnings && uv run --no-sync pytest tests/unit/db/adapters/oracle/test_driver_core.py -q --tb=short && uv run --no-sync mypy python/vertebra/db/adapters/oracle/driver.py
```

## Acceptance Criteria

- [x] `OracleColumn` exposes `char_length: Option<usize>` in Rust and Python stubs (`_native.pyi`) without breaking existing `OracleColumn(...)` construction.
- [x] `WorkerCommand::Describe` rejects DDL, DML, and PL/SQL locally before any `oracledb` wire round-trip or `ensure_fully_parsed()` call.
- [x] `WorkerCommand::Describe` parses queries via `stmt.ensure_fully_parsed()` + `stmt.out_metadata()` without fetching rows and does not set `may_have_open_txn`.
- [x] `describe()` works in pure Rust (`--no-default-features`), PyO3 (`SyncOracleClient`, `AsyncOracleClient`), and Python drivers (`SyncOracleDriver`, `AsyncOracleDriver`).
- [x] Rust unit, Python unit, typecheck, and live Oracle conformance test blueprints are implemented and scoped checks pass.

## Notes & Discoveries

- Inspect upgraded `oracledb::Statement` API for exact method names (`prepare`, `ensure_fully_parsed`, `out_metadata`, `is_query` / `statement_type`) and `oracledb::Metadata` character-length accessor (`max_size_chars` / `char_size` / `db_size`). If `oracledb` does not expose `char_length` separately from `max_size()`, record the detail in task notes and populate `char_length` accurately for character columns or `None` when indeterminate.

[^oracle-types]: `crates/vertebra-oracle/src/types.rs::OracleColumn`
[^oracle-sql-facts]: `crates/vertebra-oracle/src/client/sql_facts.rs::statement_facts`
[^oracle-session]: `crates/vertebra-oracle/src/client/worker/session.rs::WorkerSession`
[^oracle-handle]: `crates/vertebra-oracle/src/client/worker/handle.rs::OracleWorkerHandle`
[^oracle-py-client]: `crates/vertebra-oracle/src/client/py.rs::SyncOracleClient`
[^oracle-pyi]: `python/vertebra/db/adapters/oracle/_native.pyi`
[^oracle-driver]: `python/vertebra/db/adapters/oracle/driver.py::SyncOracleDriver`
