---
type: Task
id: "ch03:t23"
chapter_id: ch03-sqlspec-data-plane
title: "Centralize StatementConfig, switch to Vertebra codecs, and fix DuckDB defaults in Oracle data dictionary, SQLite core, and DuckDB core"
description: "Replace sqlspec.utils.serializers imports with Vertebra codecs across oracle/data_dictionary.py, sqlite/core.py, and duckdb/core.py, replace sqlite/core.py native_statement_config with centralized _driver/config.py native_statement_config, route duckdb/core.py through build_cached_statement_config(dialect, driver_profile), and default DuckDB SQLSpec extension cache flags to False."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch03:t12"
  - "ch03:t15"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/data_dictionary.py:1-60"
  - "src/py/vertebra/extensions/sqlspec/adapters/sqlite/core.py:35-175"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/core.py:30-145"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/core.py:210-245"
  - "src/py/tests/unit/extensions/sqlspec/test_data_dictionary.py:1-100"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py:1-100"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py:1-100"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/data_dictionary.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/core.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_data_dictionary.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py
estimated_loc: 120
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: 43379f14
sources:
  - id: oracle-dd
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/oracle/data_dictionary.py"
    title: "Oracle SQLSpec data dictionary metadata helpers"
  - id: sqlite-core
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/sqlite/core.py::default_statement_config"
    title: "SQLite SQLSpec core StatementConfig builder"
  - id: duckdb-core
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/duckdb/core.py::default_statement_config"
    title: "DuckDB SQLSpec core StatementConfig and connection config defaults"
tags:
  - sqlspec
  - sqlite
  - duckdb
  - oracle
  - statement-config
  - serializers
---

# Task ch03:t23: Centralize `StatementConfig`, switch to Vertebra codecs, and fix DuckDB defaults in Oracle data dictionary, SQLite core, and DuckDB core

## Objective & Scope Boundary

Replace `sqlspec.utils.serializers` with `vertebra.utils.serializers` in `oracle/data_dictionary.py`, `sqlite/core.py`, and `duckdb/core.py`, replace SQLite's duplicated `native_statement_config` with centralized `native_statement_config` from `_driver/config.py`, delegate DuckDB `StatementConfig` creation to `build_cached_statement_config("duckdb", driver_profile, ...)`, and align SQLSpec DuckDB connection defaults (`parquet_metadata_cache=False`, `httpfs_connection_caching=False`, `enable_http_metadata_cache=False`) with `ch03:t12`[^oracle-dd][^sqlite-core][^duckdb-core].

In scope:
- Replacing `from_json` with `decode_json` in `src/py/vertebra/extensions/sqlspec/adapters/oracle/data_dictionary.py`.
- Replacing `from_json`/`to_json` with `decode_json`/`encode_json`, deleting the duplicated local `native_statement_config` (lines 86–124), and routing `default_statement_config()` through centralized `native_statement_config` from `vertebra.extensions.sqlspec._driver.config` in `src/py/vertebra/extensions/sqlspec/adapters/sqlite/core.py`.
- Replacing `from_json`/`to_json` with `decode_json`/`encode_json`, routing `build_statement_config`/`default_statement_config` through `build_cached_statement_config("duckdb", driver_profile, ...)` (passing the `DriverParameterProfile` instance directly), and changing lines 223–225 defaults in `src/py/vertebra/extensions/sqlspec/adapters/duckdb/core.py` from `True` to `False`.
- Unit tests in `test_data_dictionary.py`, `adapters/test_sqlite.py`, and `adapters/test_duckdb.py`.

Out of scope:
- SQLite and DuckDB ADK store modules (owned by `ch03:t26`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/oracle/data_dictionary.py:1-60`: `from_json` import and usages.
- `src/py/vertebra/extensions/sqlspec/adapters/sqlite/core.py:35-175`: `from_json`/`to_json` import, `build_profile`, and `default_statement_config`.
- `src/py/vertebra/extensions/sqlspec/adapters/duckdb/core.py:30-145`: `from_json`/`to_json` import, `build_statement_config`, and `default_statement_config`.
- `src/py/vertebra/extensions/sqlspec/adapters/duckdb/core.py:210-245`: `build_connection_config` defaulting `parquet_metadata_cache`, `httpfs_connection_caching`, `enable_http_metadata_cache` to `True`.
- `src/py/tests/unit/extensions/sqlspec/test_data_dictionary.py:1-100`: data dictionary tests.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py:1-100`: SQLite SQLSpec adapter tests.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py:1-100`: DuckDB SQLSpec adapter tests.

## Contracts & Edge Cases

1. **DuckDB SQLSpec connection config defaults (`src/py/vertebra/extensions/sqlspec/adapters/duckdb/core.py:223-225`)**:
   - `"parquet_metadata_cache": bool(raw.pop("parquet_metadata_cache", False))`
   - `"httpfs_connection_caching": bool(raw.pop("httpfs_connection_caching", False))`
   - `"enable_http_metadata_cache": bool(raw.pop("enable_http_metadata_cache", False))`
2. **Cached `StatementConfig`**: `sqlite.core.default_statement_config()` delegates to centralized `native_statement_config` and `duckdb.core.default_statement_config()` delegates to `build_cached_statement_config("duckdb", driver_profile)` using `encode_json` and `decode_json` (both keyed with `compiled_cache_enabled`); custom `json_serializer` overrides in `duckdb.core.build_statement_config(json_serializer=...)` return uncached custom instances.
3. **Zero `sqlspec.utils.serializers` imports** across all three files.

## Test Matrix

- `src/py/tests/unit/extensions/sqlspec/test_data_dictionary.py`: verify Oracle data dictionary JSON column metadata decoding works with Vertebra `decode_json`.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py`: assert `default_statement_config() is not default_statement_config()` and uses `encode_json`/`decode_json`.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py`: assert `default_statement_config() is not default_statement_config()`, verify `build_connection_config({})` defaults all three cache flags to `False`, and verify explicit `True` opt-in passes through.

Implement against the shared t16 configuration and projection classes. Run combined acceptance before chapter completion.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/oracle/data_dictionary.py src/py/vertebra/extensions/sqlspec/adapters/sqlite/core.py src/py/vertebra/extensions/sqlspec/adapters/duckdb/core.py src/py/tests/unit/extensions/sqlspec/test_data_dictionary.py src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/oracle/data_dictionary.py src/py/vertebra/extensions/sqlspec/adapters/sqlite/core.py src/py/vertebra/extensions/sqlspec/adapters/duckdb/core.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_data_dictionary.py src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero `sqlspec.utils.serializers` imports remain in `oracle/data_dictionary.py`, `sqlite/core.py`, and `duckdb/core.py`.
- [ ] SQLite `default_statement_config()` uses centralized `native_statement_config` (deleting its local duplicate) and DuckDB `default_statement_config()` delegates to `build_cached_statement_config("duckdb", driver_profile)`.
- [ ] DuckDB SQLSpec `build_connection_config` defaults `parquet_metadata_cache`, `httpfs_connection_caching`, and `enable_http_metadata_cache` to `False`.
- [ ] `ruff check`, `mypy`, and all three unit test files pass.
