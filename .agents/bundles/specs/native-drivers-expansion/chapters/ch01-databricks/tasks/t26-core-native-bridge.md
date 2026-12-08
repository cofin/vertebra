---
type: Task
id: "ch01-databricks:t26"
chapter_id: ch01-databricks
title: "Implement DatabricksCore"
description: "Add DatabricksCore to load vertebra._databricks lazily with typed TYPE_CHECKING imports, build sync and async native clients with the right token argument, and encode parameters to JSON."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t21"
  - "ch01-databricks:t25"
read_set:
  - "src/py/vertebra/db/adapters/bigquery/core.py:51-85"
  - "src/py/vertebra/db/adapters/databricks/config.py:1-80"
  - "src/py/vertebra/db/adapters/databricks/auth.py:1-60"
  - "src/py/vertebra/_databricks.pyi:1-80"
files:
  - src/py/vertebra/db/adapters/databricks/core.py
tests:
  - src/py/tests/unit/db/adapters/databricks/test_core.py
estimated_loc: 260
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: bigquery-core
    resource: src/py/vertebra/db/adapters/bigquery/core.py
    title: "Reference ensure_module native client helper"
  - id: cleanup-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "R1 typed native seams, R5 Python layout, and R8 lint rules"
tags:
  - databricks
  - core
  - python
---

# Implement DatabricksCore

## Objective & Scope Boundary

Add `src/py/vertebra/db/adapters/databricks/core.py` with `DatabricksCore` (`REQ-13`, `REQ-14`) [^bigquery-core] and unit tests at `src/py/tests/unit/db/adapters/databricks/test_core.py`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/bigquery/core.py:51-85` — `ensure_module(..., package=..., extra=...)` pattern [^bigquery-core].
- `src/py/vertebra/db/adapters/databricks/config.py:1-80` — `DatabricksConfig`, `effective_host_and_path`.
- `src/py/vertebra/db/adapters/databricks/auth.py:1-60` — `DatabricksTokenProvider`.
- `src/py/vertebra/_databricks.pyi:1-80` — Native client constructor.

## Contracts & Edge Cases

- Module and class ordering follow R5: docstring, imports, `TYPE_CHECKING`, `__all__` sorted per `RUF022`, public symbols, private helpers; no function-scoped imports (`PLC0415`), no `BLE001`/`S110`/`S112`, Pyright unnecessary rules clean, and complexity within workspace limits [^cleanup-spec].
- **Typed native bridge (R1):** import `AsyncDatabricksClient` and `SyncDatabricksClient` from `vertebra._databricks` (plus `ModuleType` from `types` or a typed module `Protocol`) under `TYPE_CHECKING` so `load_native_module() -> ModuleType`, `create_sync_rust_client(config) -> SyncDatabricksClient`, and `create_async_rust_client(config) -> AsyncDatabricksClient` use real stub types instead of `Any` [^cleanup-spec].
- `load_native_module()` calls `ensure_module("vertebra._databricks", package="vertebra-core[databricks]", extra="databricks")`.
- `build_token_provider(config) -> DatabricksTokenProvider` maps config auth fields one-to-one.
- `create_sync_rust_client(config)` and `create_async_rust_client(config)` pass `token=` when the provider `is_static()`, and `token_provider=provider.make_callback()` otherwise. Exactly one is passed.
- `config.token_provider` set by the caller passes through as `token_provider`.
- `encode_parameters_json(parameters) -> str | None`:
  - `None` or empty returns `None`; a `str` passes through as pre-encoded JSON.
  - `Mapping` entries become named `{name, value, type}` objects.
  - `Sequence` items become positional entries (`name` omitted). `RestStatementClient` rewrites them to `:vtb_p<n>`; Thrift sends them as `TSparkParameter` with `ordinal`.
  - Types: `bool` `BOOLEAN`, `int` `BIGINT`, `float` `DOUBLE`, `Decimal` `DECIMAL`, `date` `DATE`, `datetime` `TIMESTAMP`, `bytes` base64 `BINARY`, `None` `VOID` without `value`, `str` `STRING`.
- Google-style docstrings and no inline `#` comments.

## Test Matrix

| Case | Expected Result |
| --- | --- |
| `load_native_module` with `vertebra._databricks` hidden | `MissingDependencyError` naming `vertebra-core[databricks]` |
| PAT config | Native constructor receives `token=` only |
| OAuth config | Native constructor receives a callable `token_provider` only |
| `encode_parameters_json` positional and named | Expected JSON for every listed type |
| Pre-encoded JSON string | Returned unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/adapters/databricks/test_core.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/databricks/core.py src/py/tests/unit/db/adapters/databricks/test_core.py
uv run --no-sync mypy src/py/vertebra/db/adapters/databricks/core.py
```

## Acceptance Criteria

- Native client factory methods return `SyncDatabricksClient` and `AsyncDatabricksClient` typed via `TYPE_CHECKING` with no `Any`.
- Native clients always receive exactly one of `token` or `token_provider`.
- `pytest`, `ruff check`, and `mypy` exit `0`.

[^bigquery-core]: `src/py/vertebra/db/adapters/bigquery/core.py` — Reference core helper.
[^cleanup-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — R1 typed native seams, R5 Python layout, and R8 lint rules.
