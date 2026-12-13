---
type: Task
id: "ch03:t22"
chapter_id: ch03-sqlspec-data-plane
title: "Centralize StatementConfig and switch to Vertebra codecs in Postgres core, Postgres data dictionary, and Oracle core"
description: "Delete duplicated native_statement_config copies in postgres/core.py and oracle/core.py, route build_postgres_statement_config and build_oracle_statement_config through centralized cached native_statement_config from _driver/config.py, and replace sqlspec.utils.serializers in Postgres data_dictionary."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch03:t15"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/postgres/core.py:118-160"
  - "src/py/vertebra/extensions/sqlspec/adapters/postgres/core.py:210-280"
  - "src/py/vertebra/extensions/sqlspec/adapters/postgres/data_dictionary.py:1-50"
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/core.py:185-345"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_postgres_compiler.py:1-120"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/data_dictionary.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/core.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_postgres_compiler.py
estimated_loc: 110
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: 43379f14
sources:
  - id: pg-core
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/postgres/core.py::build_postgres_statement_config"
    title: "PostgreSQL SQLSpec core StatementConfig builder"
  - id: pg-dd
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/postgres/data_dictionary.py"
    title: "PostgreSQL SQLSpec data dictionary metadata queries"
  - id: oracle-core
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/oracle/core.py::build_oracle_statement_config"
    title: "Oracle SQLSpec core StatementConfig builder"
tags:
  - sqlspec
  - postgres
  - oracle
  - statement-config
  - serializers
---

# Task ch03:t22: Centralize `StatementConfig` and switch to Vertebra codecs in Postgres core, Postgres data dictionary, and Oracle core

## Objective & Scope Boundary

Route `build_postgres_statement_config` and `build_oracle_statement_config` through centralized lock-guarded `native_statement_config` from `extensions/sqlspec/_driver/config.py` (deleting the duplicated local `native_statement_config` definitions in `postgres/core.py` and `oracle/core.py`), and remove `from sqlspec.utils.serializers import from_json` in `postgres/data_dictionary.py` in favor of `vertebra.utils.serializers.decode_json`[^pg-core][^pg-dd][^oracle-core].

In scope:
- Deleting the local `native_statement_config` copy in `src/py/vertebra/extensions/sqlspec/adapters/postgres/core.py` (lines 118–156), importing centralized `native_statement_config` from `vertebra.extensions.sqlspec._driver.config`, and routing `build_postgres_statement_config` through it (passing `allow_mixed_parameter_styles=True` and `type_coercion_map={TypedParameter: _unwrap_typed_parameter}`) so default calls return a cached `StatementConfig` keyed with `compiled_cache_enabled` and Vertebra JSON codecs.
- Replacing `from sqlspec.utils.serializers import from_json` with `from vertebra.utils.serializers import decode_json` in `src/py/vertebra/extensions/sqlspec/adapters/postgres/data_dictionary.py`.
- Deleting the local `native_statement_config` copy in `src/py/vertebra/extensions/sqlspec/adapters/oracle/core.py` (lines 191–229), importing centralized `native_statement_config` from `vertebra.extensions.sqlspec._driver.config`, and routing `build_oracle_statement_config` through it while preserving Oracle `:name` / `:1` bind styles, `TypedParameter` coercion, and Vertebra JSON codecs.
- Adding caching and codec assertions in `src/py/tests/unit/extensions/sqlspec/adapters/test_postgres_compiler.py`.

Out of scope:
- `oracle/data_dictionary.py` (owned by `ch03:t23`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/postgres/core.py:118-160`: duplicated `native_statement_config` to remove.
- `src/py/vertebra/extensions/sqlspec/adapters/postgres/core.py:210-280`: `build_postgres_statement_config`.
- `src/py/vertebra/extensions/sqlspec/adapters/postgres/data_dictionary.py:1-50`: `from_json` import and call sites.
- `src/py/vertebra/extensions/sqlspec/adapters/oracle/core.py:185-345`: `native_statement_config` and `build_oracle_statement_config`.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_postgres_compiler.py:1-120`: Postgres compiler and `StatementConfig` tests.

## Contracts & Edge Cases

1. **Template caching with dynamic cache-config invalidation**: Calling `build_postgres_statement_config()` twice with `None` returns isolated `StatementConfig` instances from a shared template while `get_cache_config().compiled_cache_enabled` stays unchanged, and reflects updated `enable_caching` if toggled; passing an explicit `StatementConfig` returns that caller-supplied instance untouched. Same for `build_oracle_statement_config()`.
2. **Vertebra codecs**: Both Postgres and Oracle `StatementConfig` instances use `vertebra.utils.serializers.encode_json` and `decode_json` by default.
3. **Data dictionary decode**: `postgres/data_dictionary.py` decodes JSON metadata via `decode_json` (accepting `str | bytes | bytearray | memoryview` directly) with zero `sqlspec.utils.serializers` imports.

## Test Matrix

- `src/py/tests/unit/extensions/sqlspec/adapters/test_postgres_compiler.py`:
  - Assert `build_postgres_statement_config() is not build_postgres_statement_config()` and `build_oracle_statement_config() is not build_oracle_statement_config()`.
  - Assert both configs bind Vertebra `encode_json` / `decode_json` and preserve native `$1..$N` / `:name` parameter compilation.
  - Assert explicit custom `statement_config` argument is returned unmodified.

Implement against the shared t16 configuration and projection classes. Run combined acceptance before chapter completion.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/postgres/core.py src/py/vertebra/extensions/sqlspec/adapters/postgres/data_dictionary.py src/py/vertebra/extensions/sqlspec/adapters/oracle/core.py src/py/tests/unit/extensions/sqlspec/adapters/test_postgres_compiler.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/postgres/core.py src/py/vertebra/extensions/sqlspec/adapters/postgres/data_dictionary.py src/py/vertebra/extensions/sqlspec/adapters/oracle/core.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_postgres_compiler.py -q --tb=short
```

## Acceptance Criteria

- [ ] Local duplicated `native_statement_config` copies in `postgres/core.py` and `oracle/core.py` are deleted and replaced by centralized `native_statement_config` from `extensions/sqlspec/_driver/config.py` with Vertebra codecs.
- [ ] Zero `sqlspec.utils.serializers` imports remain in the three edited modules.
- [ ] `ruff check`, `mypy`, and `test_postgres_compiler.py` pass.
