---
type: Task
id: "ch03:t02"
chapter_id: ch03-data
title: "Merge db/dialer and cloud auth modules into db/cloud and relocate root exports"
description: "Consolidate db/dialer/ and db/driver/{_cloud_auth,_auth_http,_aws_auth,_entra_auth}.py into db/cloud/{_common,aws,azure,gcp}.py, export token providers and scopes from vertebra.db.cloud, update all callers via symbol entries, and switch extensions/sqlspec callers."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t01"
read_set:
  - "src/py/vertebra/db/dialer/__init__.py:1-105"
  - "src/py/vertebra/db/dialer/_base.py:1-60"
  - "src/py/vertebra/db/dialer/_base.py:255-270"
  - "src/py/vertebra/db/driver/_cloud_auth.py:1-60"
  - "src/py/vertebra/db/driver/_auth_http.py:35-356"
  - "src/py/vertebra/db/driver/__init__.py:23-70"
  - "src/py/vertebra/db/driver/__init__.py:158-238"
  - "src/py/vertebra/db/__init__.py:18-38"
  - "src/py/vertebra/db/__init__.py:138-206"
  - "src/py/vertebra/extensions/sqlspec/adapters/postgres/config.py:14-48"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/__init__.py:1-85"
files:
  - .agents/bundles/specs/python-module-layout/move-map.json
  - src/py/vertebra/db/cloud/__init__.py
  - src/py/vertebra/db/cloud/_common.py
  - src/py/vertebra/db/cloud/aws.py
  - src/py/vertebra/db/cloud/azure.py
  - src/py/vertebra/db/cloud/gcp.py
  - src/py/vertebra/db/__init__.py
  - src/py/vertebra/db/driver/__init__.py
  - src/py/vertebra/db/adapters/mysql/_base.py
  - src/py/vertebra/db/adapters/mysql/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/__init__.py
tests:
  - src/py/tests/unit/db/driver/test_cloud_auth.py
  - src/py/tests/unit/db/dialer/test_aws.py
  - src/py/tests/unit/db/dialer/test_azure.py
  - src/py/tests/unit/db/adapters/mssql/test_config.py
  - src/py/tests/unit/db/adapters/mssql/test_cursor.py
  - src/py/tests/unit/db/adapters/mssql/test_driver.py
  - src/py/tests/unit/db/adapters/mysql/test_config.py
  - src/py/tests/unit/db/adapters/mysql/test_driver.py
  - src/py/tests/unit/db/adapters/postgres/test_config_cloud_auth.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_driver.py
estimated_loc: 190
plan_revision: 2
plan_commit: "85a6ab7"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 430941d5
sources:
  - id: ch03-spec
    resource: "repo:.agents/bundles/specs/python-module-layout/chapters/ch03-data/spec.md"
    title: "Chapter 03 specification"
  - id: dialer-init
    resource: "repo:src/py/vertebra/db/dialer/__init__.py"
    title: "Dialer package root renamed to db/cloud"
  - id: db-init
    resource: "repo:src/py/vertebra/db/__init__.py"
    title: "Database root lazy-export table"
  - id: db-driver-init
    resource: "repo:src/py/vertebra/db/driver/__init__.py"
    title: "Database driver root lazy-export table"
tags:
  - db-cloud
  - python-layout
  - cloud-auth
completed_at: 2026-12-15T04:33:45Z
blocked_reason: null
---

# `ch03:t02` — Merge `db/dialer/` and cloud auth modules into `db/cloud/` and relocate root exports

## Objective & Scope Boundary

Add `ch03:t02` per-file move entries and symbol entries to `move-map.json`, run the Chapter 01 rewrite script, and consolidate `db/dialer/` and `db/driver/{_cloud_auth,_auth_http,_aws_auth,_entra_auth}.py` into `db/cloud/{__init__,_common,aws,azure,gcp}.py`. Relocate token provider and `AZURE_*_SCOPE` exports from `vertebra.db.driver` to `vertebra.db.cloud` across every production and test caller, update `vertebra.db`, and switch external `extensions/` callers to package roots per Chapter 03[^ch03-spec].

## Bounded Read Manifest

- `src/py/vertebra/db/dialer/__init__.py:1-105` — Dialer root lazy exports combined into `db/cloud/__init__.py`[^dialer-init].
- `src/py/vertebra/db/dialer/_base.py:1-60`, `255-270` — Shared Google Cloud retry and TLS helpers and `"vertebra.db.dialer"` logger definition.
- `src/py/vertebra/db/driver/_cloud_auth.py:1-60` and `src/py/vertebra/db/driver/_auth_http.py:35-356` — `DatabaseTokenProvider`, `AZURE_*_SCOPE`, and HTTP helper split boundaries (shared vs AWS vs Azure).
- `src/py/vertebra/db/driver/__init__.py:23-70`, `158-238` — Cloud auth exports to remove and `cached_pid` export to add[^db-driver-init].
- `src/py/vertebra/db/__init__.py:18-38`, `138-206` — `vertebra.db.dialer` references to update to `vertebra.db.cloud`[^db-init].
- `src/py/vertebra/extensions/sqlspec/adapters/postgres/config.py:14-48` and `src/py/vertebra/extensions/sqlspec/adapters/mssql/__init__.py:1-85` — Out-of-`db` imports switched to `vertebra.db.cloud`.

## Symbol & Signature Contracts

- `src/py/vertebra/db/cloud/_common.py` — Merges shared `_auth_http.py` helpers (`is_loopback_host`, `_MAX_CREDENTIAL_RESPONSE_BYTES`, `_strip_url_scheme`, `_normalize_host`, `_should_bypass_proxy`, `_validate_http_url`, `_require_https_unless_loopback`, `_validate_timing_bounds`, `_read_secret_token_file`, `_parse_iso8601_timestamp`, `_read_credential_response`), `db/driver/_cloud_auth.py` (`AZURE_*_SCOPE`, `DatabaseTokenProvider`, `TokenSnapshot`, `_reject_awaitable`, `_resolve_snapshot_async`, `_resolve_snapshot_sync`), and `db/dialer/_base.py` (with logger updated from `"vertebra.db.dialer"` to `"vertebra.db.cloud"`).
- `src/py/vertebra/db/cloud/aws.py` — Merges AWS-only `_auth_http.py` helpers (`_AWS_ECS_LINK_LOCAL_HOSTS`, `_AWS_IMDS_LINK_LOCAL_HOSTS`, `_AWS_IPV6_METADATA_NETWORK`, `_validate_aws_sts_url`, `_validate_ecs_credentials_url`, `_validate_aws_imds_base_url`, `_read_ini_section`, `_load_aws_profile_settings`, `_resolve_ambient_aws_region`), `db/driver/_aws_auth.py`, and `db/dialer/aws.py`.
- `src/py/vertebra/db/cloud/azure.py` — Merges Azure-only `_auth_http.py` helpers (`_VALID_TENANT_ID_RE`, `_validate_azure_authority_host`, `_validate_tenant_id`), `db/driver/_entra_auth.py`, and `db/dialer/azure.py`.
- `src/py/vertebra/db/cloud/gcp.py` — Merges `db/dialer/alloydb.py` and `db/dialer/cloudsql.py` (preserving `_BaseGCPDialer`, `AlloyDB*`, `CloudSQL*`, `EphemeralCertBundle`, `generate_ephemeral_keypair`).
- `src/py/vertebra/db/cloud/__init__.py` — Lazy-exports every dialer name from `dialer/__init__.py` (updating `_base` -> `_common`, `alloydb`/`cloudsql` -> `gcp`) plus `AZURE_MSSQL_SCOPE`, `AZURE_MYSQL_SCOPE`, `AZURE_POSTGRES_SCOPE`, `AZURE_REDIS_SCOPE`, `DatabaseTokenProvider`, `AWSAuroraDSQLIAMTokenProvider`, `AWSRDSIAMTokenProvider`, and `AzureEntraTokenProvider`.
- `src/py/vertebra/db/driver/__init__.py` — Removes `_aws_auth`, `_cloud_auth`, `_entra_auth` and those eight token/scope symbols from `TYPE_CHECKING`, `__all__`, `__lazy_modules__`, and `_EXPORT_MAP` (keeping `cached_pid` exported from `ch03:t01`).
- `src/py/vertebra/db/__init__.py` — Updates `vertebra.db.dialer` references to `vertebra.db.cloud`.
- Cloud-auth symbol entries (`move-map.json`) — Map each of the eight token/scope names from `vertebra.db.driver` to `vertebra.db.cloud` so the AST rewriter splits `from vertebra.db.driver import ...` statements once across every caller: `db/adapters/mysql/_base.py`, `db/adapters/mysql/config.py`, `tests/unit/db/driver/test_cloud_auth.py`, `tests/unit/db/dialer/test_aws.py`, `tests/unit/db/dialer/test_azure.py`, `tests/unit/db/adapters/mssql/{test_config,test_cursor,test_driver}.py`, `tests/unit/db/adapters/mysql/{test_config,test_driver}.py`, `tests/unit/db/adapters/postgres/test_config_cloud_auth.py`, and `tests/unit/db/adapters/redis_valkey/test_driver.py`.
- Out-of-`db` root-import switches:
  - `extensions/sqlspec/adapters/postgres/config.py`, `extensions/sqlspec/adapters/postgres/_typing.py`, `extensions/sqlspec/adapters/mysql/config.py`, `extensions/sqlspec/adapters/mysql/_typing.py`, `extensions/sqlspec/adapters/mssql/__init__.py` -> import `DEFAULT_CONNECTOR_RETRY_*`, `validate_connector_retry_config`, `DatabaseTokenProvider`, and `AzureEntraTokenProvider` from `vertebra.db.cloud` (never `vertebra.db.cloud._common`).

## Edge Cases & Error Semantics

- **Cross-package `_common` privacy**: `db/adapters/databricks/auth.py` and `db/adapters/{mysql,mssql}/config.py` / `postgres/{config,options}.py` reside inside `vertebra.db`, so importing `vertebra.db.cloud._common` is valid; callers outside `vertebra.db` (all `extensions/` modules) must import from `vertebra.db.cloud`.
- **Import-cycle freedom**: `db/cloud/` imports zero modules from `db/driver/` or `db/adapters/`, keeping the dependency graph strictly acyclic.
- **Test string literals**: Confirm the rewrite script updates `tests/unit/db/dialer/test_retry.py` (`logger="vertebra.db.dialer"`) and `tests/unit/db/dialer/test_cloudsql_alloydb.py` (`'vertebra.db.dialer*'` strings) cleanly to `vertebra.db.cloud`.

## Public-Seam Test Blueprint

- Run `tests/unit/db/dialer/`, `tests/unit/db/driver/test_cloud_auth.py`, `tests/unit/extensions/sqlspec/test_config_generics.py`, and `tests/unit/extensions/sqlalchemy/test_dialects.py` to confirm dialers, token providers, lazy exports, and `cached_pid` resolve identically through `vertebra.db.cloud` and `vertebra.db.driver`.

## Verification

```bash
uv run --no-sync ruff check src/py tools && uv run --no-sync mypy src/py/vertebra tools && uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/db/dialer src/py/tests/unit/db/driver/test_cloud_auth.py src/py/tests/unit/db/adapters/mssql src/py/tests/unit/db/adapters/mysql src/py/tests/unit/db/adapters/postgres/test_config_cloud_auth.py src/py/tests/unit/db/adapters/redis_valkey/test_driver.py src/py/tests/unit/extensions/sqlspec/test_config_generics.py src/py/tests/unit/extensions/sqlalchemy/test_dialects.py -q --tb=short
```

## Acceptance Criteria

- `src/py/vertebra/db/dialer/` and `db/driver/{_cloud_auth,_auth_http,_aws_auth,_entra_auth}.py` are deleted and replaced by `db/cloud/{__init__,_common,aws,azure,gcp}.py`.
- `vertebra.db.cloud` exports all dialers, token providers, and `AZURE_*_SCOPE` constants; `vertebra.db.driver` removes the token/scope exports and exports `cached_pid`.
- Zero `extensions/` modules import `vertebra.db.cloud._common`; Ruff, Mypy, and targeted unit tests exit `0`.

## Notes & Discoveries

- `db/adapters/databricks/auth.py` stays in `databricks/` and imports `is_loopback_host` from `vertebra.db.cloud._common`.
