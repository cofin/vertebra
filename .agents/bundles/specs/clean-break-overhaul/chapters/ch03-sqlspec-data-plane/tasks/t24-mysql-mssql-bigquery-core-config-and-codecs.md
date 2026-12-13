---
type: Task
id: "ch03:t24"
chapter_id: ch03-sqlspec-data-plane
title: "Centralize StatementConfig and switch to Vertebra codecs in MySQL, MSSQL, and BigQuery core modules"
description: "Replace sqlspec.utils.serializers with vertebra.utils.serializers and route build_statement_config and default_statement_config through build_cached_statement_config in mysql/core.py, mssql/core.py, and bigquery/core.py."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch03:t15"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/mysql/core.py:30-130"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:30-125"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/core.py:30-160"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py:1-120"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/core.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py
estimated_loc: 110
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: 43379f14
sources:
  - id: mysql-core
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mysql/core.py::default_statement_config"
    title: "MySQL SQLSpec core StatementConfig builder"
  - id: mssql-core
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py::default_statement_config"
    title: "MSSQL SQLSpec core StatementConfig builder"
  - id: bq-core
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/bigquery/core.py::default_statement_config"
    title: "BigQuery SQLSpec core StatementConfig builder"
tags:
  - sqlspec
  - mysql
  - mssql
  - bigquery
  - statement-config
  - serializers
---

# Task ch03:t24: Centralize `StatementConfig` and switch to Vertebra codecs in MySQL, MSSQL, and BigQuery core modules

## Objective & Scope Boundary

Remove `sqlspec.utils.serializers` from `mysql/core.py`, `mssql/core.py`, and `bigquery/core.py` and delegate their `build_statement_config` / `default_statement_config` builders to `build_cached_statement_config` using Vertebra `encode_json` and `decode_json`[^mysql-core][^mssql-core][^bq-core].

In scope:
- Replacing `from sqlspec.utils.serializers import from_json, to_json` with `from vertebra.utils.serializers import decode_json, encode_json` across all three core modules.
- Delegating `build_statement_config` and `default_statement_config` to `build_cached_statement_config` while keeping `BIGQUERY_STATEMENT_CONFIG` and custom serializer overrides intact.
- Updating `src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py` to verify cache isolation and Vertebra codec defaults across MySQL, MSSQL, and BigQuery.

Out of scope:
- ADK store modules under `mysql/adk/`, `mssql/adk/`, and `bigquery/adk/` (owned by `ch03:t25`, `ch03:t26`, and `ch03:t27`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/mysql/core.py:30-130`: serializer imports, `build_statement_config`, and `default_statement_config`.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:30-125`: serializer imports, `build_statement_config`, and `default_statement_config`.
- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/core.py:30-160`: serializer imports, `build_statement_config`, `default_statement_config`, and `BIGQUERY_STATEMENT_CONFIG`.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py:1-120`: cross-adapter contract test suite.

## Contracts & Edge Cases

1. **Default parameters**: Change `json_serializer: Callable[[Any], str] = encode_json` and `json_deserializer: Callable[[str | bytes | bytearray | memoryview], Any] = decode_json` (or `None` defaulting inside `build_cached_statement_config`).
2. **Cache hit vs. custom override**: Calling `default_statement_config()` returns the exact same cached `StatementConfig` object; calling `build_statement_config(json_serializer=custom_fn)` returns a fresh `StatementConfig` with `custom_fn` wired without polluting the default cache.
3. **Preserve dialect profiles**: Preserve MySQL `%s`/positional, MSSQL `@p1` / T-SQL, and BigQuery `@name` GoogleSQL parameter profiles and output transformers.

## Test Matrix

- `src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py`:
  - Assert `default_statement_config() is not default_statement_config()` for MySQL, MSSQL, and BigQuery.
  - Assert `BIGQUERY_STATEMENT_CONFIG is not bigquery.core.default_statement_config()`.
  - Assert custom `json_serializer` overrides produce an independent `StatementConfig`.

Implement against the shared t16 configuration and projection classes. Run combined acceptance before chapter completion.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/mysql/core.py src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py src/py/vertebra/extensions/sqlspec/adapters/bigquery/core.py src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/mysql/core.py src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py src/py/vertebra/extensions/sqlspec/adapters/bigquery/core.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `sqlspec.utils.serializers` imports remain in `mysql/core.py`, `mssql/core.py`, and `bigquery/core.py`.
- [ ] All three dialects route `default_statement_config()` through `build_cached_statement_config` with Vertebra codecs.
- [ ] `ruff check`, `mypy`, and `test_adapter_contract.py` pass.
