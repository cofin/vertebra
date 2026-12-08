---
type: Task
id: "ch04-db-adapters:t34"
chapter_id: ch04-db-adapters
title: "Delete native codec fallbacks behind _vertebra probes"
description: "Call stub-declared vertebra._vertebra functions directly and delete the pure-Python fallback bodies in oracle, mssql, postgres, mysql, and duckdb adapters."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch04-db-adapters:t31"
  - "ch04-db-adapters:t32"
  - "ch04-db-adapters:t33"
read_set:
  - src/py/vertebra/_vertebra.pyi
  - "src/py/vertebra/db/adapters/oracle/core.py::OracleCore"
  - "src/py/vertebra/db/adapters/mssql/core.py::MSSQLCore.rewrite_placeholders"
  - "src/py/vertebra/db/adapters/postgres/core.py::PostgreSQLCore"
  - "src/py/vertebra/db/adapters/postgres/config.py::PostgreSQLConfig.resolve_iam_password_sync"
  - "src/py/vertebra/db/adapters/mysql/config.py::MySQLConfig.resolve_iam_password_sync"
  - "src/py/vertebra/db/adapters/duckdb/config.py::DuckDBConfig.bootstrap_statements"
files:
  - src/py/vertebra/db/adapters/oracle/core.py
  - src/py/vertebra/db/adapters/mssql/core.py
  - src/py/vertebra/db/adapters/postgres/core.py
  - src/py/vertebra/db/adapters/postgres/config.py
  - src/py/vertebra/db/adapters/mysql/config.py
  - src/py/vertebra/db/adapters/duckdb/config.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - CHANGELOG.md
tests:
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_vector_wire_codecs.py
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
  - src/py/tests/unit/db/test_postgres_native_copy.py
  - src/py/tests/unit/db/test_postgres_driver.py
  - src/py/tests/unit/db/test_mysql_driver.py
estimated_loc: 420
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: 45e6e825
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: 45e6e825
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register and Classification Contract"
  - id: vertebra-stub
    resource: src/py/vertebra/_vertebra.pyi
    title: "Core extension stub declaring codec functions"
tags:
  - adapters
  - native
  - dead-code
  - public-surface
---

# Delete native codec fallbacks behind `_vertebra` probes

## Objective & Scope Boundary

Implement PA-10 for the adapters: `vertebra._vertebra` is mandatory, so stub-declared codecs, the DuckDB `bootstrap_statements` builder, and the Postgres and MySQL GCP token cache are called directly and their Python fallbacks are deleted. The root PA-10 row names each of these. Class `behavior_change`, public. [^scout-db-adapters] [^chapter-spec] [^root-spec] [^vertebra-stub]

## Bounded Read Manifest

- `_vertebra.pyi` entries for every function named below.
- Each probe site and its fallback body.

## Contracts & Edge Cases

- `oracle/core.py`: call `_vertebra_mod.<fn>` directly for `parse_tnsnames_ora` (with `resolve_tns_alias_raw` delegating to native `parse_tnsnames_ora` so `TCPS` and TNS retry/timeout attributes are preserved), `encode_ttc_session_attrs`, the eight `encode_/decode_oracle_vector_*` functions, `encode_oson_payload`, and `decode_oson_payload`; delete each fallback body. Keep the result normalization the native branch applies today.
- `mssql/core.py::MSSQLCore.rewrite_placeholders`: return `_vertebra.rewrite_mssql_placeholders(sql)` with the current `str`/`int` normalization; delete the `_mssql` probe and the Python state machine.
- `postgres/core.py`: call `encode_pg_jsonb` and `decode_pgcopy_rows` directly, keeping the trailer error translation. `encode_pgcopy_rows` keeps its Python body for `flags != 0` or extension bytes and calls native otherwise.
- `postgres/config.py` and `mysql/config.py`: use `SyncGcpTokenCache`/`AsyncGcpTokenCache` imported from `vertebra._vertebra`; delete the `access_token`/`bearer_token` fallback branch and the module-level `import_optional` in `mysql/config.py`.
- `duckdb/config.py::DuckDBConfig.bootstrap_statements`: call `duckdb_bootstrap_statements` directly and delete the Python `SET` list.
- Delete the `python-fallback` parametrization of `test_mssql_placeholder_rewriter_counts_existing_at_p_placeholders` and any test that monkeypatches `import_optional` to force a fallback.
- TNS packet encoders were handled in `t10` and stay Python.
- Add one `CHANGELOG.md` entry under the unreleased heading for this change, in the same commit.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| MSSQL rewrite | `"SELECT ? , $2"` | Same native result |
| Oracle vector roundtrip | f32 vector | Same bytes and values |
| PGCOPY trailer missing | truncated payload | `ValueError("Unexpected EOF before PGCOPY trailer")` |
| IAM token | `enable_iam_auth=True` with `access_token` option | Token from `SyncGcpTokenCache` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_mssql_driver.py src/py/tests/unit/db/test_oracle_adapter.py src/py/tests/unit/db/test_vector_wire_codecs.py src/py/tests/unit/db/test_enterprise_olap_drivers.py src/py/tests/unit/db/test_postgres_native_copy.py src/py/tests/unit/db/test_postgres_driver.py src/py/tests/unit/db/test_mysql_driver.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/oracle/core.py src/py/vertebra/db/adapters/mssql/core.py src/py/vertebra/db/adapters/postgres/core.py src/py/vertebra/db/adapters/postgres/config.py src/py/vertebra/db/adapters/mysql/config.py src/py/vertebra/db/adapters/duckdb/config.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/oracle/core.py src/py/vertebra/db/adapters/mssql/core.py src/py/vertebra/db/adapters/postgres/core.py src/py/vertebra/db/adapters/postgres/config.py src/py/vertebra/db/adapters/mysql/config.py src/py/vertebra/db/adapters/duckdb/config.py && uv run --no-sync mypy src/py/vertebra/db/adapters/oracle/core.py src/py/vertebra/db/adapters/mssql/core.py src/py/vertebra/db/adapters/postgres/core.py src/py/vertebra/db/adapters/postgres/config.py src/py/vertebra/db/adapters/mysql/config.py src/py/vertebra/db/adapters/duckdb/config.py
```

## Acceptance Criteria

- `git grep -n 'import_optional("vertebra._vertebra")' src/py/vertebra/db/adapters` is empty.
- `git grep -n 'getattr(_vertebra_mod' src/py/vertebra/db/adapters` is empty.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register and Classification Contract.
[^vertebra-stub]: `src/py/vertebra/_vertebra.pyi` — Core extension stub declaring codec functions.
