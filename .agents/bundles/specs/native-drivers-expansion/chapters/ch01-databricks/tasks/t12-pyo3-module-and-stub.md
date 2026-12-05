---
type: Task
id: "ch01-databricks:t12"
chapter_id: ch01-databricks
title: "Implement PyO3 _databricks module and PEP 561 type stub"
description: "Expose SyncDatabricksClient and AsyncDatabricksClient in vertebra._databricks (gil_used = false), write _databricks.pyi, and verify stubtest and runtime tests."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t11"
read_set:
  - "src/rs/vertebra-bigquery/src/lib.rs:810-874"
  - "src/py/vertebra/_bigquery.pyi:72-120"
  - "src/py/vertebra/_bigquery.pyi:200-250"
  - "src/rs/vertebra-databricks/src/cursor.rs:1-60"
files:
  - src/rs/vertebra-databricks/src/lib.rs
  - src/py/vertebra/_databricks.pyi
tests:
  - src/py/tests/unit/db/test_databricks_extension.py
estimated_loc: 245
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: bigquery-lib
    resource: src/rs/vertebra-bigquery/src/lib.rs
    title: "Reference gil_used = false PyO3 module entrypoint"
  - id: bigquery-pyi
    resource: src/py/vertebra/_bigquery.pyi
    title: "Reference fail-loud PEP 561 type stub"
  - id: adr-004
    resource: .agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "ShmCapsule ArrowCursor handoff and extension rules"
tags:
  - databricks
  - pyo3
  - stubs
  - rust
  - python
---

# Implement PyO3 _databricks module and PEP 561 type stub

## Objective & Scope Boundary

Complete `src/rs/vertebra-databricks/src/lib.rs` with `SyncDatabricksClient`, `AsyncDatabricksClient`, and `#[pymodule(gil_used = false)] pub fn _databricks`, author the exact fail-loud stub `src/py/vertebra/_databricks.pyi`, and add unit tests exercising the compiled extension (`REQ-02`, `REQ-03`, `REQ-05`, `REQ-14`).

Do not edit adapter files under `src/py/vertebra/db/adapters/databricks/` in this task.

## Bounded Read Manifest

- `src/rs/vertebra-bigquery/src/lib.rs:810-874` — `construct_py_arrow_cursor`, `spawn_rust_db_task_with_attr`, and `#[pymodule(gil_used = false)]`.
- `src/py/vertebra/_bigquery.pyi:72-120` — Stub exports and `@final` client constructor signature.
- `src/py/vertebra/_bigquery.pyi:200-250` — `cursor()` factory and `Sync*Cursor` stub conventions.
- `src/rs/vertebra-databricks/src/cursor.rs:1-60` — `pub(crate)` helper exports and `register`.

## Symbol & Signature Contracts

### Module `vertebra._databricks` (`gil_used = false`)

- Constants: `__version__: str`, `FREE_THREADED: bool`, `GIL_USED: bool` (`False`).
- `__all__ = ["FREE_THREADED", "GIL_USED", "AsyncDatabricksClient", "AsyncDatabricksCursor", "SyncDatabricksClient", "SyncDatabricksCursor", "__version__"]`.
- `DATABRICKS_COMPLETION_DRAINER_ATTR = "_vertebra_databricks_completion_drainer"`.

### `SyncDatabricksClient` and `AsyncDatabricksClient` (`frozen`, `@final`)

Constructor signature (identical for sync and async):

```python
def __new__(
    cls,
    host: str,
    http_path: str = "",
    *,
    token: str | None = None,
    token_provider: Callable[[bool], str] | None = None,
    warehouse_id: str | None = None,
    catalog: str | None = None,
    schema: str | None = None,
    protocol: str = "auto",
    wait_timeout_secs: int = 30,
    query_timeout_ms: int | None = None,
    disposition: str = "external_links",
    ca_pem: bytes | None = None,
    user_agent: str | None = None,
) -> Self: ...
```

Read-only properties: `host: str`, `http_path: str`, `warehouse_id: str | None`, `protocol: str`, `closed: bool`.

Methods (async counterparts return `Awaitable[...]` via `TaskAwaitable`, except `attach_lease` and `cursor` which are sync):
- `query(sql, *, parameters_json=None, catalog=None, schema=None, wait_timeout_secs=None, query_timeout_ms=None, disposition=None, byte_limit=None, row_limit=None) -> DatabricksQueryResult`
- `query_arrow(sql, *, parameters_json=None, catalog=None, schema=None, wait_timeout_secs=None, query_timeout_ms=None, disposition=None, byte_limit=None, row_limit=None) -> ArrowCursor`. Calls `construct_py_arrow_cursor` with the unregistered `ShmRegion`.
- `fetch_rows(sql: str, *, parameters_json: str | None = None, catalog: str | None = None, schema: str | None = None, query_timeout_ms: int | None = None) -> list[tuple[Any, ...]]`
- `fetch_dicts(sql: str, *, parameters_json: str | None = None, catalog: str | None = None, schema: str | None = None, query_timeout_ms: int | None = None) -> list[dict[str, Any]]`
- `fetch_value(sql: str, *, parameters_json: str | None = None, catalog: str | None = None, schema: str | None = None, query_timeout_ms: int | None = None) -> Any`
- `execute_dml(sql: str, *, parameters_json: str | None = None, catalog: str | None = None, schema: str | None = None, query_timeout_ms: int | None = None) -> tuple[int, None]`
- `cancel(statement_id: str | None = None) -> None`
- `attach_lease(release: Callable[[], object]) -> None`
- `close() -> None` (calls `close_async()` and releases `LeaseGuard`).
- `cursor(*, catalog=None, schema=None, wait_timeout_secs=None, query_timeout_ms=None, disposition=None, param_encoder=None, lazy_begin=False) -> SyncDatabricksCursor | AsyncDatabricksCursor`. `param_encoder` accepts `(sql: str, params: Any) -> tuple[str, str | None]`.

### `src/py/vertebra/_databricks.pyi`

- Declares `@type_check_only` `TypedDict`s: `DatabricksColumnSchema`, `DatabricksQueryMetadata`, `DatabricksQueryResult`.
- Declares exact matching defaults, positional-or-keyword markers, keyword-only `*` markers, docstrings, and `@final` decorators so `python -m mypy.stubtest vertebra._databricks` passes with zero allowlist entries.

## Edge Cases & Error Semantics

- Require exactly one of `token` or `token_provider` (if both are `None`, raise `InterfaceError`; if `token_provider` is non-callable, raise `TypeError` / `InterfaceError`). If both are supplied, prefer `token_provider` only when explicit — better: raise `InterfaceError("Supply either token or token_provider, not both")`.
- `fetch_value` returns `None` when the result contains zero rows or zero columns.
- `execute_dml` returns `(num_dml_affected_rows.unwrap_or(0), None)`.
- Every single-call method delegates directly to `DatabricksClient::execute_statement` (no second execution path).
- Async methods invoke `spawn_rust_db_task_with_attr_and_cancel` using `DATABRICKS_COMPLETION_DRAINER_ATTR`.

## Public-Seam Test Blueprint

In `src/py/tests/unit/db/test_databricks_extension.py` using a lightweight Python `http.server` loopback server:

1. `vertebra._databricks.GIL_USED is False` and all `__all__` exports exist.
2. Constructor rejects missing auth, both `token` and `token_provider`, invalid `protocol`, and cluster path with `protocol="rest"`.
3. `SyncDatabricksClient` and `AsyncDatabricksClient` (`@pytest.mark.anyio`) execute `query`, `fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml`, `query_arrow` (validating `ArrowCursor` + zero-row schema + clean drop), and PEP 249 `cursor()` against the loopback REST endpoint.
4. `attach_lease` invokes its release callable exactly once on `close()` and on garbage collection when `close()` is omitted.
5. `401` triggers the Python `token_provider(True)` refresh callback without deadlocking under a multi-threaded `concurrent.futures.ThreadPoolExecutor`.
6. Raised exceptions are exact instances of `vertebra._vertebra.DatabaseError` subclasses (`isinstance(exc, ProgrammingError)` etc.) with redacted tokens.

## Verification

Build the debug extension, run fail-loud `stubtest`, verify zero `ring` edges, and run the extension unit tests.

```bash
uv run --no-sync maturin develop --uv -m src/rs/vertebra-databricks/Cargo.toml
PYTHONPATH="src/py:." uv run --no-sync python -m mypy.stubtest vertebra._databricks
uv run --no-sync pytest src/py/tests/unit/db/test_databricks_extension.py -q --tb=short
```

## Acceptance Criteria

- `vertebra._databricks` builds cleanly with `gil_used = false` and passes `mypy.stubtest` with zero errors.
- All single-call methods and both cursors share `DatabricksClient::execute_statement`.
- `ArrowCursor` transfers via `vertebra.ShmCapsule` with clean producer callback teardown.
- All extension unit tests pass.

## Notes & Discoveries

- Remember PEP 585/604 typing and zero inline `#` comments inside Python test files.

[^bigquery-lib]: `src/rs/vertebra-bigquery/src/lib.rs` — Reference PyO3 module entrypoint.
[^bigquery-pyi]: `src/py/vertebra/_bigquery.pyi` — Reference PEP 561 stub file.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Cross-extension `ShmCapsule` rules.
