---
type: Task
id: "ch06:t15"
chapter_id: ch06-mssql-db2-sybase-mongodb-datafusion
title: "MongoDB Python GSSAPI configuration, kwargs forwarding, and _mongodb.pyi (#482)"
description: "Support auth_mechanism='GSSAPI', authMechanismProperties URL parsing, and GSSAPI fields in MongoDBConfig, build_mongodb_client_kwargs, and _mongodb.pyi."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t14"
read_set:
  - "src/py/vertebra/db/adapters/mongodb/config.py:44-82"
  - "src/py/vertebra/db/adapters/mongodb/config.py:134-170"
  - "src/py/vertebra/db/adapters/mongodb/config.py:198-235"
  - "src/py/vertebra/db/adapters/mongodb/config.py:255-320"
  - "src/py/vertebra/db/adapters/mongodb/core.py:98-142"
  - "src/py/vertebra/_mongodb.pyi:10-45"
  - "src/py/vertebra/_mongodb.pyi:235-280"
  - "src/py/vertebra/_mongodb.pyi:390-435"
  - "src/py/tests/unit/db/adapters/mongodb/test_config.py:156-195"
files:
  - src/py/vertebra/db/adapters/mongodb/config.py
  - src/py/vertebra/db/adapters/mongodb/core.py
  - src/py/vertebra/_mongodb.pyi
tests:
  - src/py/tests/unit/db/adapters/mongodb/test_config.py
estimated_loc: 150
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b663cba5b
sources:
  - id: mongo-config-rs
    resource: "repo:src/rs/vertebra-mongodb/src/config.rs::MongoClientConfig"
    title: "MongoDB Rust config and authentication mechanism parser"
tags:
  - mongodb
  - gssapi
  - config
  - stubs
completed_at: 2026-12-16T19:22:39Z
blocked_reason: null
---

# Task ch06:t15 — MongoDB Python GSSAPI configuration, kwargs forwarding, and _mongodb.pyi (#482)

## Objective & Scope Boundary

Expose `auth_mechanism="GSSAPI"`, `gssapi_service_name`, `gssapi_service_realm`, and `gssapi_canonicalize_host_name` (including `authMechanismProperties` URL parsing) in `MongoDBConfig`, forward them in `build_mongodb_client_kwargs`, and update `src/py/vertebra/_mongodb.pyi`[^mongo-config-rs]. Completes GitHub issue `#482`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mongodb/config.py:44-82`, `134-170`, `198-235`, `255-320` (`MongoDBConfig`, `pool_key`, `_validate_auth_and_tls`, `_apply_url_query_params`)
- `src/py/vertebra/db/adapters/mongodb/core.py:98-142` (`build_mongodb_client_kwargs`)
- `src/py/vertebra/_mongodb.pyi:10-45`, `235-280`, `390-435` (`GSSAPI_AUTH_COMPILED`, `SyncMongoDBClient.__new__`, `AsyncMongoDBClient.__new__`)
- `src/py/tests/unit/db/adapters/mongodb/test_config.py:156-195` (`test_mongodb_config_validation_errors` existing `gssapi-upper` / `gssapi-lower` cases)

## Contracts & Edge Cases

- In `src/py/vertebra/db/adapters/mongodb/config.py`:
  - Remove the `NotSupportedError` rejection of `auth_mechanism == "GSSAPI"` from `_validate_auth_and_tls()`.
  - Add `gssapi_service_name: str | None = None`, `gssapi_service_realm: str | None = None`, and `gssapi_canonicalize_host_name: str | bool | None = None` on `MongoDBConfig`, include them in `pool_key()`, validate non-empty/NUL-free strings and canonicalization values (`none`, `forward`, `forwardAndReverse`, `bool`), and parse `authMechanismProperties` (`SERVICE_NAME:...`, `SERVICE_REALM:...`, `CANONICALIZE_HOST_NAME:...`) in `from_url()`.
  - Normalize `gssapi_canonicalize_host_name` booleans (`True` -> `"forward"`, `False` -> `"none"`) cleanly for Rust forwarding.
- In `src/py/vertebra/db/adapters/mongodb/core.py`:
  - Forward `gssapi_service_name`, `gssapi_service_realm`, and normalized `gssapi_canonicalize_host_name` in `build_mongodb_client_kwargs(config)`.
- In `src/py/vertebra/_mongodb.pyi`:
  - Declare `GSSAPI_AUTH_COMPILED: bool` in `__all__` and module scope, and add the three optional `gssapi_*` parameters on `SyncMongoDBClient.__new__` and `AsyncMongoDBClient.__new__`.

## Test Matrix

- Update `src/py/tests/unit/db/adapters/mongodb/test_config.py`:
  - Remove the obsolete `gssapi-upper` and `gssapi-lower` `NotSupportedError` cases from `test_mongodb_config_validation_errors` (lines 169-170 and 184-185).
  - Add `@pytest.mark.parametrize` cases verifying `MongoDBConfig(auth_mechanism="GSSAPI", gssapi_service_name="mongodb", gssapi_service_realm="EXAMPLE.COM", gssapi_canonicalize_host_name="forward")` and `MongoDBConfig.from_url("mongodb://user@db.example/?authMechanism=GSSAPI&authMechanismProperties=SERVICE_NAME:custom,SERVICE_REALM:CORP.NET,CANONICALIZE_HOST_NAME:true")` validate, populate `pool_key()`, and forward into `build_mongodb_client_kwargs`.
  - Verify invalid `gssapi_canonicalize_host_name` or NUL/empty values raise `ImproperConfigurationError`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/mongodb/config.py src/py/vertebra/db/adapters/mongodb/core.py src/py/vertebra/_mongodb.pyi src/py/tests/unit/db/adapters/mongodb/test_config.py && uv run --no-sync mypy src/py/vertebra/db/adapters/mongodb/config.py src/py/vertebra/db/adapters/mongodb/core.py src/py/vertebra/_mongodb.pyi src/py/tests/unit/db/adapters/mongodb/test_config.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/mongodb/test_config.py -q --tb=short
```

## Acceptance Criteria

- `MongoDBConfig` and `build_mongodb_client_kwargs` parse, validate, and forward all `GSSAPI` parameters.
- `_mongodb.pyi` matches `vertebra._mongodb` exports and constructor signatures.
- `ruff`, `mypy`, and `test_config.py` pass cleanly.
