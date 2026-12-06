---
type: Task
id: "ch04-db-adapters:t01"
chapter_id: ch04-db-adapters
title: "Shared TLS profile check and dialer-aware driver builder"
description: "Replace four normalize_tls_profile copies and three dialer-aware build_sync_driver/build_async_driver pairs with one implementation in db/driver/_common.py."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/oracle/core.py::OracleCore.normalize_tls_profile"
  - "src/py/vertebra/db/adapters/mysql/core.py::MySQLCore.normalize_tls_profile"
  - "src/py/vertebra/db/adapters/mssql/core.py::MSSQLCore.normalize_tls_profile"
  - "src/py/vertebra/db/adapters/postgres/options.py::normalize_tls_profile"
  - "src/py/vertebra/db/adapters/mysql/config.py::MySQLConfig.build_sync_driver"
  - "src/py/vertebra/db/adapters/mssql/config.py::MSSQLConfig.build_sync_driver"
  - "src/py/vertebra/db/adapters/postgres/config.py::PostgreSQLConfig.build_sync_driver"
  - "src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig.build_sync_driver"
files:
  - src/py/vertebra/db/driver/_common.py
  - src/py/vertebra/db/adapters/oracle/core.py
  - src/py/vertebra/db/adapters/mysql/core.py
  - src/py/vertebra/db/adapters/mssql/core.py
  - src/py/vertebra/db/adapters/postgres/options.py
  - src/py/vertebra/db/adapters/mysql/config.py
  - src/py/vertebra/db/adapters/mssql/config.py
  - src/py/vertebra/db/adapters/postgres/config.py
tests:
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_postgres_options_and_binds.py
  - src/py/tests/unit/db/test_cloud_dialers.py
estimated_loc: 160
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: c195d9f9
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:40:00Z"
commit: c195d9f9
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - deduplication
  - tls
---

# Shared TLS profile check and dialer-aware driver builder

## Objective & Scope Boundary

Create `db/driver/_common.py` with one TLS profile check and one dialer-aware driver builder, then point every engine at it. Class `equivalent`. `db/driver/_common.py` belongs to ch03 and stays unedited. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- The four `normalize_tls_profile` bodies named in `read_set`; Oracle and MySQL also reject `strict` with an engine-specific message.
- `build_sync_driver` and `build_async_driver` on `MySQLConfig`, `MSSQLConfig`, and `PostgreSQLConfig`.
- `BaseDatabaseConfig.build_sync_driver` for the default shape.

## Contracts & Edge Cases

- `normalize_tls_profile(value: object, *, strict_unsupported_by: str | None = None) -> str`. With an engine label, `strict` raises `ImproperConfigurationError` with the exact current message, for example `tls_profile \`strict\` is not available for the Oracle driver: ...`.
- Oracle passes `strict_unsupported_by="Oracle"`; MySQL passes `"MySQL and MariaDB"`. Keep each message byte-identical.
- MSSQL and Postgres pass nothing (`None`): both accept `strict` today. Their only error is the shared invalid-value text `invalid TLS profile {value!r}: expected \`compatible\` or \`strict\``, which all four engines raise byte-identically.
- `OracleCore`, `MySQLCore`, and `MSSQLCore` keep a public `normalize_tls_profile` static method whose body is one call to the shared function. `postgres/options.py` imports the shared function and keeps the name in `__all__`.
- `build_dialer_driver(config: BaseDatabaseConfig, registry: Any, *, sync: bool) -> Any` resolves the class with `config.resolve_driver_classes()`, the broker from `config.broker` or `registry._broker`, and the dialer from `registry.get_dialer(config.to_cloud_dialer_config(), sync=sync)`.
- Each config keeps `build_sync_driver` and `build_async_driver` as one-line calls to `build_dialer_driver`.
- `_config.py` declares `__all__ = ("build_dialer_driver", "normalize_tls_profile")` and imports nothing from `vertebra.db.adapters.<engine>`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Strict on Oracle | `OracleCore.normalize_tls_profile("strict")` | Same `ImproperConfigurationError` text as before |
| Unknown profile | `normalize_tls_profile("tls13")` | `invalid TLS profile 'tls13': expected ...` |
| Cloud SQL dialer | `MySQLConfig(cloud_sql_instance=...)` built via registry | Driver receives the sync dialer |
| No registry | `build_dialer_driver(cfg, None, sync=False)` | Async driver with `dialer=None` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_mysql_driver.py src/py/tests/unit/db/test_mssql_driver.py src/py/tests/unit/db/test_oracle_adapter.py src/py/tests/unit/db/test_postgres_options_and_binds.py src/py/tests/unit/db/test_cloud_dialers.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/driver/_common.py src/py/vertebra/db/adapters/mysql src/py/vertebra/db/adapters/mssql src/py/vertebra/db/adapters/oracle src/py/vertebra/db/adapters/postgres && uv run --no-sync ruff format --check src/py/vertebra/db/driver/_common.py src/py/vertebra/db/adapters/mysql src/py/vertebra/db/adapters/mssql src/py/vertebra/db/adapters/oracle src/py/vertebra/db/adapters/postgres && uv run --no-sync mypy src/py/vertebra/db/driver/_common.py src/py/vertebra/db/adapters/mysql src/py/vertebra/db/adapters/mssql src/py/vertebra/db/adapters/oracle src/py/vertebra/db/adapters/postgres
```

## Acceptance Criteria

- `git grep -n 'def normalize_tls_profile' src/py/vertebra/db/adapters` shows only the shared function and three one-line static methods.
- No config defines its own dialer-resolution body.
- Listed tests pass unchanged.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
