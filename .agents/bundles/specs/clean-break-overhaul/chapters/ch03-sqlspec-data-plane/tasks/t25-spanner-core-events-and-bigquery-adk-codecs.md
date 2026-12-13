---
type: Task
id: "ch03:t25"
chapter_id: ch03-sqlspec-data-plane
title: "Centralize StatementConfig and switch to Vertebra codecs in Spanner core, Spanner events, and BigQuery ADK common"
description: "Delete duplicated native_statement_config in spanner/core.py, route Spanner default_statement_config through centralized native_statement_config from _driver/config.py, and replace sqlspec.utils.serializers with vertebra.utils.serializers in spanner/core.py, spanner/events.py, and bigquery/adk/_common.py."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch03:t15"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py:25-60"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py:110-235"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py:1-30"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py:115-190"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py:420-447"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/_common.py:1-80"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_adk_events.py:1-100"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery_adk_events.py:1-100"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/_common.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_adk_events.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery_adk_events.py
estimated_loc: 80
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: 43379f14
sources:
  - id: spanner-core
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py::default_statement_config"
    title: "Spanner SQLSpec core StatementConfig builder"
  - id: spanner-events
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py"
    title: "Spanner SQLSpec events backend serialization"
  - id: bq-adk-common
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/_common.py"
    title: "BigQuery ADK shared JSON serialization helpers"
tags:
  - sqlspec
  - spanner
  - bigquery
  - statement-config
  - serializers
---

# Task ch03:t25: Centralize `StatementConfig` and switch to Vertebra codecs in Spanner core, Spanner events, and BigQuery ADK common

## Objective & Scope Boundary

Route `src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py::default_statement_config` (both `"googlesql"` and `"spangres"` dialects) through centralized lock-guarded `native_statement_config` from `extensions/sqlspec/_driver/config.py` (deleting Spanner's local `native_statement_config` duplicate) and replace `sqlspec.utils.serializers` with `vertebra.utils.serializers` (`encode_json`, `decode_json`) across `spanner/core.py`, `spanner/events.py`, and `bigquery/adk/_common.py`[^spanner-core][^spanner-events][^bq-adk-common].

In scope:
- Deleting the local `native_statement_config` copy in `spanner/core.py` (lines 115–153), importing centralized `native_statement_config` from `vertebra.extensions.sqlspec._driver.config`, and replacing `to_json` with `encode_json` in `spanner/core.py` lines 34, 155–230.
- Updating `spanner/events.py` lines 13, 126, 175, 430, 441 to use `encode_json` and `decode_json`.
- Updating `bigquery/adk/_common.py` lines 9 and 74 to use `encode_json`.
- Adding caching and codec assertions in `test_spanner_adk_events.py` and `test_bigquery_adk_events.py`.

Out of scope:
- `spanner/adk/*` stores (owned by `ch03:t27` and `ch03:t32`) and `bigquery/adk/memory.py` (owned by `ch03:t26`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py:25-60`: `to_json` import.
- `src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py:110-235`: duplicated `native_statement_config` and `default_statement_config` for GoogleSQL and Spangres.
- `src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py:1-30`: `from_json`/`to_json` imports.
- `src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py:115-190`: event payload encode/decode paths.
- `src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py:420-447`: event metadata helpers.
- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/_common.py:1-80`: BigQuery ADK JSON helper.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_adk_events.py:1-100`: Spanner ADK/events tests.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery_adk_events.py:1-100`: BigQuery ADK/events tests.

## Contracts & Edge Cases

1. `spanner.core.default_statement_config("googlesql")` and `default_statement_config("spangres")` return distinct cached `StatementConfig` instances via centralized `native_statement_config` (keyed with `compiled_cache_enabled`), each using Vertebra `encode_json` / `decode_json`.
2. `spanner/events.py` decodes JSON payloads from `str | bytes | bytearray | memoryview` directly with `decode_json` without extra `.decode("utf-8")` copies.
3. Zero `sqlspec.utils.serializers` imports remain in the three files.

## Test Matrix

- `src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_adk_events.py`: verify `default_statement_config("googlesql") is not default_statement_config("googlesql")`, distinctness from `"spangres"`, and Spanner events encode/decode round-trips.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery_adk_events.py`: verify BigQuery ADK JSON encoding round-trips via `encode_json`.

Implement against the shared t16 configuration and projection classes. Run combined acceptance before chapter completion.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/_common.py src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_adk_events.py src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery_adk_events.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/_common.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_adk_events.py src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery_adk_events.py -q --tb=short
```

## Acceptance Criteria

- [x] Local `native_statement_config` duplicate in `spanner/core.py` is deleted and `default_statement_config` caches both `"googlesql"` and `"spangres"` configs through centralized `native_statement_config`.
- [x] Zero `sqlspec.utils.serializers` imports remain in `spanner/core.py`, `spanner/events.py`, and `bigquery/adk/_common.py`.
- [x] `ruff check`, `mypy`, and both test suites pass.
