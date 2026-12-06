---
type: Task
id: "ch05-sqlspec:t01"
chapter_id: ch05-sqlspec
title: "Share ADK module helpers across engines"
description: "Replace per-engine copies of ADK settings, JSON codec, JSON-dict, embedding, and UTC helpers with the _adk.py versions, and fold eight exec/select wrappers into one bind helper."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlspec/_adk.py::adk_settings"
  - "src/py/vertebra/extensions/sqlspec/_adk.py::resolve_json_codecs"
  - "src/py/vertebra/extensions/sqlspec/_adk.py::exec_adk_sync"
  - "src/py/vertebra/extensions/sqlspec/adapters/mysql/adk.py::_extract_adk_config"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk.py::_adk_config"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/adk.py::_adk_settings"
files:
  - src/py/vertebra/extensions/sqlspec/_adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk.py
tests:
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
estimated_loc: 350
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T23:05:00Z"
last_verified_commit: 234bd468
last_reviewed_commit: 234bd468
verification_evidence: "Dual review remediated at 234bd468: ruff/mypy/pyright 0 errors across 136 files; 1,965 passed in 43.95s; provider/_sync.py and provider/_async.py aligned; review_setup validate exit 0"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T23:05:00Z"
commit: 12d1501a
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md
    title: "Scout audit: SQLSpec Extension"
  - id: adk-base
    resource: src/py/vertebra/extensions/sqlspec/_adk/__init__.py
    title: "Shared ADK store bases and helpers"
tags:
  - sqlspec
  - cleanup
  - adk
  - duplication
---

# Share ADK module helpers across engines

## Objective & Scope Boundary

Remove scout findings 3 and 5 [^scout]. Every engine reads ADK settings and JSON codecs through one helper in `_adk.py` [^adk-base]. Class: `equivalent`. Requirements: R1, R3.

## Bounded Read Manifest

- `_adk.py::adk_settings`, `::resolve_json_codecs`, `::_should_unpack`, and the eight `exec_adk_*`, `select_adk_*`, `select_one_adk_*`, `select_value_adk_*` functions.
- Settings copies: `adapters/sqlite/adk.py::_adk_settings`, `adapters/mssql/adk.py::_adk_settings`, `adapters/oracle/adk.py::_adk_settings`, `adapters/spanner/adk.py::_adk_settings`, `adapters/duckdb/adk.py::_adk_config`, `adapters/mysql/adk.py::_extract_adk_config`.
- Codec copies: `_resolve_json_codecs` in `adapters/{bigquery,mssql,mysql,oracle,spanner}/adk.py`.
- `_decode_json_dict` in `adapters/{bigquery,oracle,postgres,spanner}/adk.py`; `_item_embedding` in `adapters/{mysql,sqlite}/adk.py`; `_ensure_utc` in `adapters/{duckdb,mysql}/adk.py`.

## Contracts & Edge Cases

- Delete every settings copy and call `_adk.py::adk_settings`. Type its `config` argument as the SQLSpec config base that declares `extension_config`, and drop the `Mapping` re-checks on that attribute.
- Delete codec copies except where defaults differ. MySQL and Spanner pass different defaults; keep each as a one-line call `resolve_json_codecs(config, default_serializer=..., default_deserializer=...)` on the shared helper.
- Move one `decode_json_dict`, one `item_embedding`, and one `ensure_utc` into `_adk.py` and delete the copies. Keep the strictest variant only after diffing all copies; when bodies differ in output, keep the engine copy and record why.
- Replace the eight `exec/select*` helpers with `adk_bind_args(params, *, unpack) -> tuple[Any, ...]`. Callers write `driver.select(sql, *adk_bind_args(params, unpack=self._unpack_params))`.
- Keep `_adk.py` lines 23-35 (`ensure_module(..., package="google-adk")`) and `_row_field` unchanged.
- Update `_adk.py::__all__` to the new names. `_adk.py` is private, so no alias is kept.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Settings read | Config with `extension_config={'adk': {...}}` on each engine | Same table names and options as before |
| Codec defaults | MySQL and Spanner configs without `driver_features` codecs | Engine defaults still apply |
| Bind args | `params=None`, tuple, mapping | `()`, unpacked tuple, `(mapping,)` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py \
  src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py \
  src/py/tests/unit/extensions/test_sqlspec_spanner.py \
  src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py \
  src/py/tests/unit/extensions/test_sqlspec_bigquery.py \
  src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py \
  src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py \
  -q --tb=short
```

## Acceptance Criteria

- `git grep -n "def _adk_settings\|def _adk_config\|def _extract_adk_config\|def exec_adk_\|def select_adk_" src/py/vertebra/extensions/sqlspec` returns nothing.
- All listed ADK test files pass with the same pass count as the baseline run.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^adk-base]: `src/py/vertebra/extensions/sqlspec/_adk/__init__.py` — Shared ADK store bases and helpers.
