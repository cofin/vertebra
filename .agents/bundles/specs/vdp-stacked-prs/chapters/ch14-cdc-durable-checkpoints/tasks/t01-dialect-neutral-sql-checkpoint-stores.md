---
type: Task
id: "ch14:t01"
chapter_id: ch14-cdc-durable-checkpoints
title: "Add dialect-neutral SyncSQLCheckpointStore and AsyncSQLCheckpointStore"
description: "Implement CheckpointConflictError, DurableCheckpoint, SyncSQLCheckpointStore, and AsyncSQLCheckpointStore in vertebra.db.driver.change_stream supporting Oracle, PostgreSQL, SQLite, and DuckDB atomic CAS persistence."
status: stable
state: completed
priority: P2
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: []
read_set:
  - python/vertebra/db/driver/change_stream.py
  - python/vertebra/db/driver/_common.py
  - python/vertebra/db/driver/_sync.py
  - python/vertebra/db/driver/_async.py
  - python/vertebra/db/driver/__init__.py
  - python/vertebra/db/__init__.py
  - python/vertebra/db/adapters/postgres/change_stream.py
  - tests/unit/db/test_cdc.py
files:
  - python/vertebra/db/driver/change_stream.py
  - python/vertebra/db/driver/__init__.py
  - python/vertebra/db/__init__.py
tests:
  - tests/unit/db/test_cdc.py
estimated_loc: 420
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "b6340af54"
sources:
  - id: py-cdc-stream
    resource: repo:python/vertebra/db/driver/change_stream.py::SyncMemoryCASCheckpointStore
    title: "Existing CAS checkpoint validation and in-memory stores"
  - id: py-driver-common
    resource: repo:python/vertebra/db/driver/_common.py::ORACLE_DIALECT_TAG
    title: "Engine-neutral dialect tag constants for adapter-free dialect detection"
  - id: py-driver-sync
    resource: repo:python/vertebra/db/driver/_sync.py::SyncDatabaseDriver
    title: "Sync SQL driver execute, execute_dml, and select_one_or_none methods"
  - id: py-driver-async
    resource: repo:python/vertebra/db/driver/_async.py::AsyncDatabaseDriver
    title: "Async SQL driver execute, execute_dml, and select_one_or_none methods"
  - id: py-pg-sql-store
    resource: repo:python/vertebra/db/adapters/postgres/change_stream.py::SQLPostgresCheckpointStore
    title: "Existing PostgreSQL SQL CAS checkpoint implementation reference"
tags:
  - cdc
  - sql
  - cas
  - checkpoints
  - python
---

# `ch14:t01` — Dialect-Neutral `SyncSQLCheckpointStore` & `AsyncSQLCheckpointStore`

## Objective & Scope Boundary

Add engine-neutral `CheckpointConflictError`, `DurableCheckpoint`, `SyncSQLCheckpointStore`, and `AsyncSQLCheckpointStore` to [`python/vertebra/db/driver/change_stream.py`](../../../../../../../python/vertebra/db/driver/change_stream.py)[^py-cdc-stream] supporting Oracle (`:1`), PostgreSQL (`$1`), SQLite (`?`), and DuckDB (`?`) with canonical deterministic JSON cursor payloads and atomic `(stream_key, next_event_id, version)` CAS upsert semantics.

In scope:
- `CheckpointConflictError(SerializationFailure)`, `DurableCheckpoint`, `SQLCheckpointDialect = Literal["oracle", "postgres", "sqlite", "duckdb"]`, `SyncSQLCheckpointStore[CheckpointT]`, and `AsyncSQLCheckpointStore[CheckpointT]`.
- Shared deterministic JSON payload serialization/deserialization helpers (`_encode_checkpoint_payload`, `_decode_checkpoint_payload`) reused by `ch14:t02`.
- Lazy re-exports from `python/vertebra/db/driver/__init__.py` and `python/vertebra/db/__init__.py`.
- Unit tests in `tests/unit/db/test_cdc.py` exercising real SQLite/DuckDB databases and Oracle/PostgreSQL dialect contract doubles.

Out of scope:
- Object-store checkpoint stores (`ch14:t02`) and `OracleChangeStream` / `AsyncPollingChangeStreamSource` wiring (`ch14:t03`).

## Bounded Read Manifest

- `python/vertebra/db/driver/change_stream.py` — Existing `_CASCheckpointLike`, `_validate_cas_save`, and memory CAS stores.
- `python/vertebra/db/driver/_common.py` — `ORACLE_DIALECT_TAG`, `POSTGRES_DIALECT_TAG`, `SQLITE_DIALECT_TAG`, `DUCKDB_DIALECT_TAG`.
- `python/vertebra/db/driver/_sync.py` and `_async.py` — `execute_dml`, `execute`, `select_one_or_none` contracts.
- `python/vertebra/db/driver/__init__.py` and `python/vertebra/db/__init__.py` — Lazy export tables (`__all__`, `_EXPORT_MAP`).
- `python/vertebra/db/adapters/postgres/change_stream.py` — Reference `SQLPostgresCheckpointStore` conventions.
- `tests/unit/db/test_cdc.py` — Existing CDC unit test doubles and conventions.

## Symbol & Signature Contracts

Reference shared architecture in [`spec.md`](../spec.md):

- **`CheckpointConflictError(SerializationFailure)`**:
  - `__init__(self, message: str = "CDC checkpoint compare-and-swap conflict", *, stream_key: str | None = None, expected_version: int | None = None, actual_version: int | None = None) -> None`.
- **`DurableCheckpoint(FrozenBaseStruct, frozen=True)`**:
  - Fields: `stream_key: str`, `cursor: dict[str, Any]`, `next_event_id: int`, `version: int = 1`.
  - Validates non-empty `stream_key`, `next_event_id >= 1`, `version >= 1`, and provides `advance(*, cursor: Mapping[str, Any], next_event_id: int) -> DurableCheckpoint`.
- **`SQLCheckpointDialect`**: `Literal["oracle", "postgres", "sqlite", "duckdb"]` (accepting `"postgresql"` alias normalized to `"postgres"`).
- **`SyncSQLCheckpointStore[CheckpointT: _CASCheckpointLike]`** and **`AsyncSQLCheckpointStore[CheckpointT: _CASCheckpointLike]`**:
  - `__init__(self, driver: Any, *, table_name: str = "vertebra_cdc_checkpoints", dialect: SQLCheckpointDialect | Literal["postgresql"] | None = None, checkpoint_type: type[CheckpointT] | None = None, key_extractor: Callable[[CheckpointT], str] | None = None, check_monotonic: Callable[[CheckpointT, CheckpointT], str | None] | None = None, conflict_error_factory: Callable[[str, str, int | None, int | None], Exception] | None = None) -> None`.
  - `ddl(self) -> str`: validates `table_name` via `validate_identifier(..., allow_dots=True)` and renders dialect-appropriate table DDL (`VARCHAR2(512) PRIMARY KEY`, `CLOB`, `NUMBER(19)` on Oracle; `VARCHAR(512) PRIMARY KEY`, `TEXT`, `BIGINT` on PostgreSQL, SQLite, and DuckDB; Oracle uses an `ORA-00955`-safe anonymous PL/SQL block or `CREATE TABLE` catching `ORA-00955`).
  - `ensure_table(self) -> None` (sync `threading.Lock` / async `asyncio.Lock` double-checked idempotent init).
  - `load(self, stream_key: str, /) -> CheckpointT | None` (positional-only `stream_key` so generic instances satisfy adapter protocols such as `OracleCheckpointStore.load(table_key: str, /)` under `mypy --strict` and `pyright`): queries `SELECT cursor_payload, next_event_id, version FROM <table> WHERE stream_key = <p1>`, decodes canonical JSON back into `checkpoint_type` (default `DurableCheckpoint`), and verifies that the row's DB columns (`next_event_id`, `version`) match the decoded JSON payload fields, raising `DataError` on any divergence.
  - `save(self, checkpoint: CheckpointT, *, expected: CheckpointT | None = None) -> CheckpointT`:
    - Validates `expected` invariants locally first (`version == 1` on create; matching `stream_key`, `version == expected.version + 1`, `next_event_id >= expected.next_event_id`, `check_monotonic(checkpoint, expected)` on update).
    - **Oracle (`:1`)**:
      - Create: `INSERT INTO <table> (stream_key, cursor_payload, next_event_id, version) VALUES (:1, :2, :3, 1)` catching `IntegrityError` -> raise conflict.
      - Update: `UPDATE <table> SET cursor_payload = :1, next_event_id = :2, version = version + 1 WHERE stream_key = :3 AND version = :4 AND next_event_id <= :5`; verify `rowcount == 1` via `execute_dml` (falling back to `execute` return count when `execute_dml` absent on minimal doubles), else raise conflict.
    - **PostgreSQL (`$1`)**:
      - Create: `INSERT INTO <table> (stream_key, cursor_payload, next_event_id, version) VALUES ($1, $2, $3, 1) ON CONFLICT (stream_key) DO NOTHING RETURNING version` via `select_one_or_none` (`None` -> conflict).
      - Update: `UPDATE <table> SET cursor_payload = $2, next_event_id = $3, version = version + 1 WHERE stream_key = $1 AND version = $4 AND next_event_id <= $3 RETURNING version` (`None` -> conflict).
    - **SQLite & DuckDB (`?`)**:
      - Create: `INSERT INTO <table> (stream_key, cursor_payload, next_event_id, version) VALUES (?, ?, ?, 1)` catching `IntegrityError` -> conflict (checking `rowcount == 1`).
      - Update: `UPDATE <table> SET cursor_payload = ?, next_event_id = ?, version = version + 1 WHERE stream_key = ? AND version = ? AND next_event_id <= ?`; verify `rowcount == 1` via `execute_dml`/`execute`, else raise conflict.

## Edge Cases & Error Semantics

- **Dialect Auto-Detection Purity**: When `dialect is None`, inspect `getattr(getattr(driver, "config", None), "dialect_tag", 0)` against `ORACLE_DIALECT_TAG`, `POSTGRES_DIALECT_TAG`, `SQLITE_DIALECT_TAG`, and `DUCKDB_DIALECT_TAG`[^py-driver-common] without importing any `vertebra.db.adapters.*` module. Raise `ImproperConfigurationError` if the dialect cannot be inferred or is unsupported.
- **Oracle `ORA-00955` Race**: When `ensure_table()` runs concurrently from two processes against Oracle, catching `ORA-00955` (name already used by existing object) keeps `ensure_table()` strictly idempotent while propagating genuine permission or syntax errors.
- **Corrupt or Divergent JSON Cursor Payload**: If `cursor_payload` fails JSON decoding into `checkpoint_type`, or if the DB row's `next_event_id` or `version` column diverges from the decoded JSON `cursor_payload` (`decoded.next_event_id != int(row_next_event_id)` or `decoded.version != int(row_version)`), raise `DataError` loudly instead of returning `None` or silently trusting one copy over the other.
- **Canonical Determinism**: Encode `cursor_payload` via `msgspec.json.encode(..., order="deterministic").decode("utf-8")` so semantically equal nested dicts (such as MongoDB resume tokens or custom cursors) always persist identically.
- **Driver Contract Flexibility**: Support drivers exposing `execute_dml(sql, params) -> (rowcount, lastrowid)`[^py-driver-sync][^py-driver-async] as well as lightweight stand-ins exposing `execute(sql, params) -> int`.

## Public-Seam Test Blueprint

In `tests/unit/db/test_cdc.py`:
- **Real SQLite (Sync & Async)**: `SyncSQLCheckpointStore` over `SyncSQLiteDriver(SQLiteConfig(path=tmp_path / "cp.db"))` and `AsyncSQLCheckpointStore` over `AsyncSQLiteDriver`: `load()` returns `None` initially, `save(v1, expected=None)` creates row, duplicate create raises `CheckpointConflictError`, `save(v2, expected=v1)` succeeds, stale `save(v2_stale, expected=v1)` fails, `next_event_id` regression fails, and 6-worker barrier race yields exactly 1 winner and 5 conflicts.
- **Real DuckDB (Sync & Async)**: Parametrized DuckDB round-trip + CAS conflict test (guarded with `pytest.importorskip("vertebra.db.adapters.duckdb._native")`).
- **Oracle (`:1`) Dialect Contract**: Verify Oracle DDL syntax (`VARCHAR2(512)`/`CLOB`/`NUMBER(19)`), `:1..:5` bind parameters, `INSERT` catching `IntegrityError` -> `CheckpointConflictError`, `UPDATE ... WHERE version = :4` returning `rowcount=1` (success) vs `rowcount=0` (raises `CheckpointConflictError`), and `ORA-00955` idempotency on `ensure_table()`.
- **PostgreSQL (`$1`) Dialect Contract**: Verify `$1..$4` placeholders, `ON CONFLICT (stream_key) DO NOTHING RETURNING version`, and `UPDATE ... RETURNING version` handling `None` -> `CheckpointConflictError` (matching `SQLPostgresCheckpointStore`[^py-pg-sql-store] semantics).
- **Custom Checkpoint Struct & Metadata Integrity**: Verify round-tripping `OracleCheckpoint` through `SyncSQLCheckpointStore(checkpoint_type=OracleCheckpoint, ...)` preserves `table_key`, `scn`, `next_event_id`, and `version` cleanly, and verify `load()` raises `DataError` when DB columns (`next_event_id`, `version`) diverge from decoded JSON `cursor_payload` or when `cursor_payload` contains corrupt JSON.

## Verification

```bash
uv run --no-sync ruff check python/vertebra/db/driver/change_stream.py python/vertebra/db/driver/__init__.py python/vertebra/db/__init__.py tests/unit/db/test_cdc.py && uv run --no-sync mypy python/vertebra/db/driver/change_stream.py python/vertebra/db/driver/__init__.py tests/unit/db/test_cdc.py && uv run --no-sync pyright python/vertebra/db/driver/change_stream.py && uv run --no-sync pytest tests/unit/db/test_cdc.py -k "sql_checkpoint or checkpoint" -q --tb=short
```

## Acceptance Criteria

1. `SyncSQLCheckpointStore` and `AsyncSQLCheckpointStore` pass all SQLite, DuckDB, PostgreSQL (`$1`), and Oracle (`:1`) CAS, monotonicity, and concurrent-writer race tests.
2. `python/vertebra/db/driver/change_stream.py` imports zero `vertebra.db.adapters.*` modules and passes strict `ruff`, `mypy`, and `pyright`.
3. `CheckpointConflictError`, `DurableCheckpoint`, `SyncSQLCheckpointStore`, and `AsyncSQLCheckpointStore` are exported cleanly from `vertebra.db.driver` and `vertebra.db`.

## Notes & Discoveries

- `SyncDatabaseDriver.execute_dml` and `AsyncDatabaseDriver.execute_dml` already return `(rowcount, lastrowid)` natively across Vertebra SQL drivers, giving reliable `rowcount == 1` CAS verification on Oracle, SQLite, and DuckDB without driver-specific cursor hacks.

[^py-cdc-stream]: `python/vertebra/db/driver/change_stream.py::SyncMemoryCASCheckpointStore` — Existing CAS checkpoint validation and in-memory stores.
[^py-driver-common]: `python/vertebra/db/driver/_common.py::ORACLE_DIALECT_TAG` — Engine-neutral dialect tag constants for adapter-free dialect detection.
[^py-driver-sync]: `python/vertebra/db/driver/_sync.py::SyncDatabaseDriver` — Sync SQL driver `execute`, `execute_dml`, and `select_one_or_none` methods.
[^py-driver-async]: `python/vertebra/db/driver/_async.py::AsyncDatabaseDriver` — Async SQL driver `execute`, `execute_dml`, and `select_one_or_none` methods.
[^py-pg-sql-store]: `python/vertebra/db/adapters/postgres/change_stream.py::SQLPostgresCheckpointStore` — Existing PostgreSQL SQL CAS checkpoint implementation reference.
