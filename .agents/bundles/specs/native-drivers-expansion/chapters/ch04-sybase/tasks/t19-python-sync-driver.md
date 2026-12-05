---
type: Task
id: "ch04-sybase:t19"
chapter_id: ch04-sybase
title: "Implement SyncSybaseDriver and sync unit tests"
description: "Create _sync.py implementing SyncSybaseDriver with broker lease attachment, single-call runner methods, cursor(), Arrow IPC export, transactions, cancel(), and connect_database()."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t18"
read_set:
  - "src/py/vertebra/db/adapters/mssql/_sync.py:31-160"
  - "src/py/vertebra/db/driver/_sync.py:1-75"
  - "src/py/vertebra/db/adapters/sybase/config.py:1-90"
files:
  - src/py/vertebra/db/adapters/sybase/_sync.py
tests:
  - src/py/tests/unit/db/test_sybase_sync_driver.py
estimated_loc: 250
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T19:45:00Z"
commit: null
sources:
  - id: mssql-sync-driver
    resource: src/py/vertebra/db/adapters/mssql/_sync.py
    title: "Reference SyncDatabaseDriver adapter with checkout broker lease"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Single-call methods and connection-scoped lease rules"
tags:
  - sybase
  - python
  - sync-driver
  - adapter
---

# Implement `SyncSybaseDriver` and sync unit tests

## Objective & Scope Boundary

Implement `SyncSybaseDriver` in `src/py/vertebra/db/adapters/sybase/_sync.py` paired with `src/py/tests/unit/db/test_sybase_sync_driver.py`. Zero inline `#` comments; Google docstrings; PEP 585/604 typing.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mssql/_sync.py:31-160`
- `src/py/vertebra/db/driver/_sync.py:1-75`
- `src/py/vertebra/db/adapters/sybase/config.py:1-90`

## Contracts & Edge Cases

- `class SyncSybaseDriver(SyncDatabaseDriver[SybaseConfig])`:
  - `dialect: ClassVar[str] = "sybase"`, `dialect_tag: ClassVar[int] = SYBASE_DIALECT_TAG`.
  - `__slots__ = ("_client", "_in_transaction")`.
  - `__init__(self, config: SybaseConfig | str | None = None, *, broker: Any = None, client: SyncSybaseClient | Any | None = None, **overrides: Any)`.
  - `connect(self) -> Self`: attach checkout broker lease via `self._attach_checkout_lease(self._client)` when `self._broker is not None`; on lease failure close any freshly created client before re-raising.
  - `cursor(self, *, lazy_begin: bool = False) -> SyncSybaseCursor`: ensure open and return `self._client.cursor(lazy_begin=lazy_begin)`.
  - Single-call query paths delegating directly to the native client's shared runner:
    - `execute` / `execute_dml` -> `self._client.execute_dml(sql, params)`
    - `execute_many` -> `self._client.execute_many(sql, parameter_sets)`
    - `execute_with_description` / `execute_tuples` -> `self._client.fetch_rows(sql, params)`
    - `select` / `select_one` (`NotFoundError` when empty) / `select_one_or_none` -> `self._client.fetch_dicts` or `fetch_rows` hydrated with `schema_type`
    - `select_value` -> `self._client.fetch_value(sql, params)`
  - Arrow IPC methods: `select_to_arrow(sql, params=None) -> ArrowCursor` and `stream_arrow_batches(sql, params=None, batch_size=1024) -> Iterator[ArrowCursor]`.
  - Transaction lifecycle: `begin(isolation_level=None)`, `commit()`, `rollback()`, `savepoint(name)` (validated with `validate_identifier`), `rollback_to_savepoint(name)`, and `transaction(isolation_level=None)` context manager rolling back on `BaseException`.
  - `cancel(self) -> None`: delegates to `self._client.cancel()`.
  - `use_database(self, database: str) -> None`: validates database name and calls `self._client.use_database(database)`.
  - **Per-database connection helper:** `connect_database(self, database: str, *, connect: bool = True) -> SyncSybaseDriver`: builds `self.config.for_database(database)`, returns a new `SyncSybaseDriver(db_config, broker=self._broker)` (calling `.connect()` when `connect=True`) usable as a context manager for isolated per-database queries.
  - `close(self) -> None`: closes native client, marks `_closed = True`, resets `_in_transaction = False`, and releases broker lease even if `close()` raises.
  - `load_from_arrow(...)`: raises `NotSupportedError("SAP ASE bulk Arrow load is not supported")` cleanly (non-goal).

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Broker lease attach + release | Fake client + stub broker | `attach_lease` called on `connect()`, released on `close()` |
| Lease failure cleanup | Broker raises `PoolExhaustedError` | Newly opened client closes before re-raising |
| `connect_database` helper | `driver.connect_database("hr", connect=False)` | New driver with `config.database == "hr"` sharing broker |
| Transaction rollback on error | `with driver.transaction(): raise ValueError` | Calls `begin()` then `rollback()`, `_in_transaction is False` |
| Single-call query surface | `select`, `select_one`, `select_value`, `execute_dml` | Routes to native `fetch_dicts`, `fetch_rows`, `fetch_value`, `execute_dml` |
| `select_one` empty | `fetch_dicts` returns `[]` | Raises `NotFoundError` |
| Invalid savepoint identifier | `savepoint("bad;name")` | Raises validation error before calling client |

## Verification

Run Ruff and bytecode compile check now. `pytest` runs in `t29`.

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/sybase/_sync.py src/py/tests/unit/db/test_sybase_sync_driver.py
uv run --no-sync python -m py_compile src/py/vertebra/db/adapters/sybase/_sync.py
```

## Acceptance Criteria

- [ ] `SyncSybaseDriver` implements every `SyncDatabaseDriver` method and delegates to native single-call methods.
- [ ] `connect_database(database)` returns an isolated driver configured for the target database.
- [ ] Checkout broker lease attaches on `connect()` and releases on error or `close()`.
- [ ] Zero inline `#` comments; unit tests cover all seven matrix rows without `class Test*`.
