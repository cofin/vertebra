---
type: Task
id: "ch06:t04"
chapter_id: ch06-mssql-db2-sybase-mongodb-datafusion
title: "SQLSpec MSSQL ca_pem and Entra parameter forwarding (#473)"
description: "Accept ca_pem and non-ROPC Entra credential parameters in MSSQLConnectionParams and SQLSpec build_connection_config, constructing AzureEntraTokenProvider while keeping ROPC rejected."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t03"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py:77-130"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:322-371"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:418-463"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:501-568"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:612-636"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py
estimated_loc: 140
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b663cba5b
sources:
  - id: sqlspec-mssql-core
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py::build_connection_config"
    title: "SQLSpec MSSQL connection config builder"
tags:
  - mssql
  - sqlspec
  - entra
  - tls
completed_at: 2026-12-16T19:27:52Z
blocked_reason: null
---

# Task ch06:t04 — SQLSpec MSSQL ca_pem and Entra parameter forwarding (#473)

## Objective & Scope Boundary

Update `MSSQLConnectionParams` and `build_connection_config` in `vertebra.extensions.sqlspec.adapters.mssql` to accept `ca_pem` (`bytes | str`) and forward non-ROPC Azure Entra credential parameters into `AzureEntraTokenProvider` / `aad_token` on `MSSQLConfig`[^sqlspec-mssql-core]. Completes GitHub issue `#473`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py:77-130` (`MSSQLConnectionParams`)
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:322-371` (`build_connection_config`)
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:418-463` (`_ENTRA_AUTH_PARAM_KEYS`, `_ODBC_KEY_MAP`, `_MSSQL_ALIAS_MAP`)
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:501-568` (`_merge_odbc_connection_string`, `_normalize_mssql_aliases_and_timeouts`)
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:612-636` (`_reject_entra_auth_params`)

## Contracts & Edge Cases

- In `src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py`:
  - Add `ca_pem: NotRequired[bytes | str | None]`, `aad_token: NotRequired[str | None]`, `tenant_id: NotRequired[str | None]`, `client_id: NotRequired[str | None]`, `client_secret: NotRequired[str | None]`, `federated_token_file: NotRequired[str | None]`, `authority_host: NotRequired[str | None]`, `scope: NotRequired[str | None]`, `token_endpoint: NotRequired[str | None]`, `imds_endpoint: NotRequired[str | None]`, `authentication: NotRequired[str | None]`, `fedauth: NotRequired[str | None]` to `MSSQLConnectionParams`.
- In `src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py`:
  - Replace `_reject_entra_auth_params` with `_extract_entra_auth_config(merged, odbc_parsed)`:
    - Continue raising `ImproperConfigurationError` for `ActiveDirectoryPassword` (Entra ROPC).
    - Map `access_token` / `aad_token` -> `aad_token` when no `token_provider` is given.
    - When non-ROPC Entra keys (`tenant_id`, `client_id`, `client_secret`, `federated_token_file`, `authority_host`, `token_endpoint`, `imds_endpoint`, `scope`, or `authentication`/`fedauth` in `{"activedirectoryserviceprincipal", "activedirectoryworkloadidentity", "activedirectorymanagedidentity", "activedirectorymsi", "activedirectorydefault", "activedirectoryinteractive"}`) appear without an explicit `token_provider`, build `AzureEntraTokenProvider(...)` and assign `merged["token_provider"]`. Reject unsupported `authentication` / `fedauth` strings cleanly.
  - Ensure `ca_pem` in `connection_config` or `overrides` passes through cleanly to `MSSQLConfig`.

## Test Matrix

- Update `src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py` (`test_mssql_sqlspec_rejects_unsupported_and_entra_params` and new `@pytest.mark.parametrize` Entra forwarding + `ca_pem` cases) verifying:
  - `ActiveDirectoryPassword` (both keyword and ODBC `connection_string`) and unknown keys (`pool_recycle`, `unknown_mssql_opt`) remain rejected.
  - Valid Entra params (`client_id`+`client_secret`+`tenant_id`, `fedauth="ActiveDirectoryDefault"`, `authentication="ActiveDirectoryServicePrincipal"`, `access_token`) forward to `MSSQLConfig.token_provider` (`AzureEntraTokenProvider`) or `aad_token`, and `ca_pem` accepts `str` and `bytes`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py -q --tb=short
```

## Acceptance Criteria

- SQLSpec MSSQL configs forward `ca_pem` and non-ROPC Entra credentials cleanly to `MSSQLConfig`.
- `ActiveDirectoryPassword` ROPC remains fail-closed with `ImproperConfigurationError`.
- `ruff`, `mypy`, and `test_mssql.py` pass with zero errors.

## Notes & Discoveries

- Full-repo `make lint` was skipped to avoid touching concurrent working-tree files owned by other `ch06` tasks; scoped `ruff check`, `ruff format --check`, `mypy`, `pyright` (on owned production files), and `pytest` (`test_mssql.py`, 146 passed) ran and passed.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/config.py` (`_INHERITED_ENDPOINT_FIELDS` / `_ENDPOINT_KEYS`) was outside `ch06:t04` file ownership; `ca_pem` and `aad_token` forward cleanly through `build_connection_config` and `MSSQLSyncConfig` / `MSSQLAsyncConfig`, while `derive_pool` endpoint inheritance in `config.py` was not modified.
- Live SQL Server / Azure Entra network authentication was not exercised; verification covered unit tests only.
