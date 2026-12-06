---
type: Task
id: "ch01-databricks:t26"
chapter_id: ch01-databricks
title: "Implement DatabricksCore"
description: "Add DatabricksCore to load vertebra._databricks lazily, build sync and async native clients with the right token argument, and encode parameters to JSON."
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
  - src/py/tests/unit/db/test_databricks_core.py
estimated_loc: 260
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: bigquery-core
    resource: src/py/vertebra/db/adapters/bigquery/core.py
    title: "Reference ensure_module native client helper"
tags:
  - databricks
  - core
  - python
---

# Implement DatabricksCore

## Objective & Scope Boundary

Add `src/py/vertebra/db/adapters/databricks/core.py` with `DatabricksCore` (`REQ-13`, `REQ-14`).

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/bigquery/core.py:51-85` — `ensure_module(..., package=..., extra=...)` pattern.
- `src/py/vertebra/db/adapters/databricks/config.py:1-80` — `DatabricksConfig`, `effective_host_and_path`.
- `src/py/vertebra/db/adapters/databricks/auth.py:1-60` — `DatabricksTokenProvider`.
- `src/py/vertebra/_databricks.pyi:1-80` — Native client constructor.

## Contracts & Edge Cases

- `load_native_module() -> Any` calls `ensure_module("vertebra._databricks", package="vertebra-core[databricks]", extra="databricks")`.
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
uv run --no-sync pytest src/py/tests/unit/db/test_databricks_core.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/databricks/core.py src/py/tests/unit/db/test_databricks_core.py
uv run --no-sync mypy src/py/vertebra/db/adapters/databricks/core.py
```

## Acceptance Criteria

- Native clients always receive exactly one of `token` or `token_provider`.
- `pytest`, `ruff check`, and `mypy` exit `0`.

[^bigquery-core]: `src/py/vertebra/db/adapters/bigquery/core.py` — Reference core helper.
