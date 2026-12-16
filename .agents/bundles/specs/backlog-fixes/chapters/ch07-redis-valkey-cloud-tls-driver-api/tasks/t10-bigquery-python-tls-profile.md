---
type: Task
id: "ch07:t10"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Wire tls_profile into Python BigQueryConfig and BigQueryCore (#486)"
description: "Add tls_profile validation and DSN/kwarg forwarding on BigQueryConfig and BigQueryCore."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch07:t09"
read_set:
  - "src/py/vertebra/db/adapters/bigquery/config.py:105-190"
  - "src/py/vertebra/db/adapters/bigquery/core.py:53-105"
  - "src/py/tests/unit/db/adapters/bigquery/test_config.py:1-120"
files:
  - src/py/vertebra/db/adapters/bigquery/config.py
  - src/py/vertebra/db/adapters/bigquery/core.py
tests:
  - src/py/tests/unit/db/adapters/bigquery/test_config.py
estimated_loc: 80
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: bq-client-rs
    resource: repo:src/rs/vertebra-bigquery/src/client.rs::BigQueryClient
    title: "BigQuery Rust client config"
tags:
  - bigquery
  - tls
  - config
completed_at: 2026-12-16T20:58:13Z
blocked_reason: null
---

# Task ch07:t10 — Wire tls_profile into Python BigQueryConfig and BigQueryCore (#486)

## Objective & Scope Boundary

Expose `tls_profile: Literal["compatible", "strict"] = "compatible"` on `BigQueryConfig` (supporting `from_dsn` query parameter parsing, validation, and `pool_key()`), keep the `ca_pem` / `tls_profile` docstring notes accurate to REST v2 (`reqwest`) while Storage Read/Write gRPC remains a `google-cloud-bigquery = "=0.19.0"` limitation recorded for `ch12`, and forward `tls_profile` in `BigQueryCore.create_sync_rust_client` / `create_async_rust_client` (`Refs #486`).

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/bigquery/config.py:105-190` (`BigQueryConfig`, `from_dsn`)
- `src/py/vertebra/db/adapters/bigquery/core.py:53-105` (`create_sync_rust_client`, `create_async_rust_client`)
- `src/py/tests/unit/db/adapters/bigquery/test_config.py:1-120`

## Contracts & Edge Cases

- Add `tls_profile: Literal["compatible", "strict"] = "compatible"` to `BigQueryConfig`, normalizing/validating via `normalize_tls_profile` (`db/driver/_common.py`) and rejecting `tls_profile="strict"` with `http://` `rest_endpoint` or `storage_endpoint` (`ImproperConfigurationError`).
- Parse `tls_profile` from `bigquery://...?tls_profile=strict` in `BigQueryConfig.from_dsn` and include `self.tls_profile` in `pool_key()` when non-default.
- Forward `tls_profile=config.tls_profile` in `BigQueryCore.create_sync_rust_client` and `BigQueryCore.create_async_rust_client`.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/bigquery/test_config.py` with `@pytest.mark.parametrize`:
  - `tls_profile` defaults to `"compatible"`, parses case-insensitively from kwargs and DSN, rejects invalid strings, and rejects `"strict"` with `http://` endpoints.
  - `BigQueryCore` forwards `tls_profile` into native `SyncBigQueryClient` / `AsyncBigQueryClient`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/bigquery/config.py src/py/vertebra/db/adapters/bigquery/core.py src/py/tests/unit/db/adapters/bigquery/test_config.py && uv run --no-sync mypy src/py/vertebra/db/adapters/bigquery/config.py src/py/vertebra/db/adapters/bigquery/core.py src/py/tests/unit/db/adapters/bigquery/test_config.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/bigquery/test_config.py -q --tb=short
```

## Acceptance Criteria

- BigQuery Python config and forwarding criteria pass with Ruff, Mypy, and `test_config.py` green (`Refs #486`).
