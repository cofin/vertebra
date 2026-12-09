---
type: Task
id: "ch01-naming-sweep:t11"
chapter_id: ch01-naming-sweep
title: "Rename Python AWS RDS and Aurora DSQL dialers and IAM token providers"
description: "Rename all 10 Python AWS dialer and IAM token provider classes to uppercase AWS/RDS/DSQL/IAM acronyms, wire them to AWSRDSDialer and AWSAuroraDSQLDialer from t01, and update MySQL, Postgres, and dialer tests."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: characterization
depends_on:
  - "ch01-naming-sweep:t01"
  - "ch01-naming-sweep:t15"
read_set:
  - "src/py/vertebra/db/dialer/aws.py:1-120"
  - "src/py/vertebra/db/dialer/aws.py:470-505"
  - "src/py/vertebra/db/dialer/__init__.py:1-60"
  - "src/py/vertebra/db/driver/_aws_auth.py:1-85"
  - "src/py/vertebra/db/driver/_aws_auth.py:195-260"
  - "src/py/vertebra/db/driver/__init__.py:1-60"
  - "src/py/vertebra/db/__init__.py:20-80"
  - "src/py/vertebra/db/__init__.py:170-210"
  - "src/py/vertebra/db/adapters/mysql/config.py:15-45"
  - "src/py/vertebra/db/adapters/postgres/config.py:25-60"
  - "src/py/vertebra/db/adapters/postgres/options.py:20-55"
files:
  - src/py/vertebra/db/__init__.py
  - src/py/vertebra/db/dialer/__init__.py
  - src/py/vertebra/db/dialer/aws.py
  - src/py/vertebra/db/driver/__init__.py
  - src/py/vertebra/db/driver/_aws_auth.py
  - src/py/vertebra/db/adapters/mysql/config.py
  - src/py/vertebra/db/adapters/postgres/config.py
  - src/py/vertebra/db/adapters/postgres/options.py
tests:
  - src/py/tests/unit/db/dialer/test_aws.py
  - src/py/tests/unit/db/dialer/test_cloudsql_alloydb.py
  - src/py/tests/unit/db/driver/test_cloud_auth.py
  - src/py/tests/unit/db/adapters/mysql/test_config.py
  - src/py/tests/unit/db/adapters/mysql/test_driver.py
  - src/py/tests/unit/db/adapters/postgres/test_config_cloud_auth.py
estimated_loc: 225
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-aws-dialer
    resource: src/py/vertebra/db/dialer/aws.py
    title: "AWS RDS and Aurora DSQL dialer wrappers"
  - id: src-aws-auth
    resource: src/py/vertebra/db/driver/_aws_auth.py
    title: "AWS SigV4 IAM database token providers"
tags:
  - naming
  - python
  - database
  - aws
---

# Task t11 — Rename Python AWS RDS and Aurora DSQL dialers and IAM token providers

## Objective & Scope Boundary

Rename all 10 Python AWS dialer and IAM token provider classes to uppercase `AWS`/`RDS`/`DSQL`/`IAM` casing [^src-aws-dialer] [^src-aws-auth] with zero aliases. Native `AWSRDSDialer` and `AWSAuroraDSQLDialer` imports in `db/dialer/aws.py` are already updated in `t01`. Update MySQL, PostgreSQL, and dialer unit tests while leaving `SyncSHMBrokerTransport` in `postgres/config.py` for `t13` and `test_registry.py` for `t12`.

## Bounded Read Manifest

- `src/py/vertebra/db/dialer/aws.py:1-120` and `470-505` — native dialer imports, `_BaseAwsRdsDialer`, `SyncAwsRdsDialer`, `AsyncAwsRdsDialer`, `_BaseAwsAuroraDsqlDialer`, `SyncAwsAuroraDsqlDialer`, `AsyncAwsAuroraDsqlDialer`, and error string at line `483`.
- `src/py/vertebra/db/dialer/__init__.py:1-60` and `src/py/vertebra/db/__init__.py:20-80,170-210` — package exports.
- `src/py/vertebra/db/driver/_aws_auth.py:1-85` and `195-260` — `_ResolvedAwsCredentials`, `_BaseAwsSigV4TokenProvider`, `AwsRdsIamTokenProvider`, `AwsAuroraDsqlIamTokenProvider`, and `__repr__` strings.
- `src/py/vertebra/db/driver/__init__.py:1-60`, `mysql/config.py:15-45`, `postgres/config.py:25-60`, `postgres/options.py:20-55` — token provider callers.

## Contracts & Edge Cases

- Rename all 10 Python AWS classes with zero aliases:
  - `SyncAwsRdsDialer` -> `SyncAWSRDSDialer`
  - `AsyncAwsRdsDialer` -> `AsyncAWSRDSDialer`
  - `_BaseAwsRdsDialer` -> `_BaseAWSRDSDialer`
  - `SyncAwsAuroraDsqlDialer` -> `SyncAWSAuroraDSQLDialer`
  - `AsyncAwsAuroraDsqlDialer` -> `AsyncAWSAuroraDSQLDialer`
  - `_BaseAwsAuroraDsqlDialer` -> `_BaseAWSAuroraDSQLDialer`
  - `AwsRdsIamTokenProvider` -> `AWSRDSIAMTokenProvider`
  - `AwsAuroraDsqlIamTokenProvider` -> `AWSAuroraDSQLIAMTokenProvider`
  - `_BaseAwsSigV4TokenProvider` -> `_BaseAWSSigV4TokenProvider`
  - `_ResolvedAwsCredentials` -> `_ResolvedAWSCredentials`
- Verify native extension imports in `db/dialer/aws.py` already use `AWSRDSDialer` and `AWSAuroraDSQLDialer` (completed in `t01`), and update `tests/unit/db/dialer/test_aws.py` to import `AWSRDSDialer` and `AWSAuroraDSQLDialer`.
- Update `__repr__` format strings in `db/driver/_aws_auth.py:206,244` to `AWSRDSIAMTokenProvider(...)` and `AWSAuroraDSQLIAMTokenProvider(...)`.
- Keep `db/__init__.py`, `db/dialer/__init__.py`, and `db/driver/__init__.py` `__all__` tuples sorted alphabetically.

## Test Matrix

- Dialer tests (`test_aws.py`, `test_cloudsql_alloydb.py`).
- Cloud auth and adapter config tests (`test_cloud_auth.py`, `mysql/test_config.py`, `mysql/test_driver.py`, `postgres/test_config_cloud_auth.py`).

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/dialer/ src/py/tests/unit/db/driver/test_cloud_auth.py src/py/tests/unit/db/adapters/mysql/test_config.py src/py/tests/unit/db/adapters/mysql/test_driver.py src/py/tests/unit/db/adapters/postgres/test_config_cloud_auth.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/dialer/ src/py/vertebra/db/driver/_aws_auth.py src/py/vertebra/db/adapters/mysql/config.py src/py/vertebra/db/adapters/postgres/
```

## Acceptance Criteria

- Zero occurrences of `*AwsRds*`, `*AwsAuroraDsql*`, `_BaseAwsSigV4TokenProvider`, or `_ResolvedAwsCredentials` remain in owned files and tests.
- `__repr__` outputs match `AWSRDSIAMTokenProvider` and `AWSAuroraDSQLIAMTokenProvider`.
- All verification commands exit `0`.

## Notes & Discoveries

- Rebuilt gitignored `vertebra._mysql` native extension with `--features test-server` (`maturin develop --uv -m src/rs/vertebra-mysql/Cargo.toml --features test-server`) so `MySQLWireTestServer` was available to execute `mysql/test_config.py` and `mysql/test_driver.py` (all 870 targeted unit tests passed).
- Repo-wide `make lint` (which auto-fixes workspace files and typechecks sibling tests still owned by pending `t12`/`t19` such as `test_registry.py` and `test_config_generics.py`) was deferred to the coordinator's chapter gate; targeted `ruff check`, `ruff format --check`, `mypy`, and `pyright` all exited `0` across all 14 owned production and test files.

[^src-aws-dialer]: `src/py/vertebra/db/dialer/aws.py` — AWS RDS and Aurora DSQL dialer wrappers.
[^src-aws-auth]: `src/py/vertebra/db/driver/_aws_auth.py` — AWS SigV4 IAM database token providers.
