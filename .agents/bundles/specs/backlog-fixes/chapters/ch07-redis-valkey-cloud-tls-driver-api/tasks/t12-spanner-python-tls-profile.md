---
type: Task
id: "ch07:t12"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Wire tls_profile into Python SpannerConfig and SpannerCore (#486)"
description: "Add tls_profile validation and DSN/kwarg forwarding on SpannerConfig and SpannerCore."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch07:t11"
read_set:
  - "src/py/vertebra/db/adapters/spanner/config.py:105-210"
  - "src/py/vertebra/db/adapters/spanner/core.py:35-72"
  - "src/py/tests/unit/db/adapters/spanner/test_config.py:1-120"
files:
  - src/py/vertebra/db/adapters/spanner/config.py
  - src/py/vertebra/db/adapters/spanner/core.py
tests:
  - src/py/tests/unit/db/adapters/spanner/test_config.py
estimated_loc: 80
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: spanner-client-rs
    resource: repo:src/rs/vertebra-spanner/src/client.rs::SpannerClient
    title: "Spanner Rust client config"
tags:
  - spanner
  - tls
  - config
completed_at: 2026-12-16T20:24:04Z
blocked_reason: null
---

# Task ch07:t12 — Wire tls_profile into Python SpannerConfig and SpannerCore (#486)

## Objective & Scope Boundary

Expose `tls_profile: Literal["compatible", "strict"] = "compatible"` on `SpannerConfig` (supporting `from_dsn`, validation, and `pool_key()`) and forward `tls_profile` in `SpannerCore.create_sync_rust_client` / `create_async_rust_client`. Covers the Python Spanner portion of GitHub issue `#486`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/spanner/config.py:105-210` (`SpannerConfig`, `from_dsn`)
- `src/py/vertebra/db/adapters/spanner/core.py:35-72` (`create_sync_rust_client`, `create_async_rust_client`)
- `src/py/tests/unit/db/adapters/spanner/test_config.py:1-120`

## Contracts & Edge Cases

- Add `tls_profile: Literal["compatible", "strict"] = "compatible"` to `SpannerConfig`, normalizing/validating via `normalize_tls_profile` and rejecting `tls_profile="strict"` with `http://` `endpoint` or `admin_endpoint` (`ImproperConfigurationError`).
- Parse `tls_profile` from `spanner://...?tls_profile=strict` in `SpannerConfig.from_dsn` and include `self.tls_profile` in `pool_key()` when non-default.
- Forward `tls_profile=config.tls_profile` in `SpannerCore.create_sync_rust_client` and `SpannerCore.create_async_rust_client`.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/spanner/test_config.py` with `@pytest.mark.parametrize`:
  - `tls_profile` defaults to `"compatible"`, parses case-insensitively from kwargs and DSN, rejects invalid strings, and rejects `"strict"` with `http://` endpoints.
  - `SpannerCore` forwards `tls_profile` into native `SyncSpannerClient` / `AsyncSpannerClient`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/spanner/config.py src/py/vertebra/db/adapters/spanner/core.py src/py/tests/unit/db/adapters/spanner/test_config.py && uv run --no-sync mypy src/py/vertebra/db/adapters/spanner/config.py src/py/vertebra/db/adapters/spanner/core.py src/py/tests/unit/db/adapters/spanner/test_config.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/spanner/test_config.py -q --tb=short
```

## Acceptance Criteria

- Issue `#486` Spanner Python config and forwarding criteria pass with Ruff, Mypy, and `test_config.py` clean.
