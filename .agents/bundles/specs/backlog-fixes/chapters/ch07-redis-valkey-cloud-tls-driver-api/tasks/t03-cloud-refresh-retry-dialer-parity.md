---
type: Task
id: "ch07:t03"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Align cloud token refresh, metadata retries, and dialer timeouts (#485)"
description: "Add transient HTTP retry handling for cloud credential requests, clamp short-TTL Azure refresh margins once on store, and add timeout support to AsyncCloudSQLDialer.connect and AsyncAlloyDBDialer.connect."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch07:t02"
read_set:
  - "src/py/vertebra/db/cloud/_common.py:189-335"
  - "src/py/vertebra/db/cloud/_common.py:482-505"
  - "src/py/vertebra/db/cloud/azure.py:105-245"
  - "src/py/vertebra/db/cloud/azure.py:595-630"
  - "src/py/vertebra/db/cloud/gcp.py:445-486"
  - "src/py/vertebra/db/cloud/gcp.py:735-759"
files:
  - src/py/vertebra/db/cloud/_common.py
  - src/py/vertebra/db/cloud/azure.py
  - src/py/vertebra/db/cloud/gcp.py
tests:
  - src/py/tests/unit/db/driver/test_cloud_auth.py
  - src/py/tests/unit/db/dialer/test_azure.py
  - src/py/tests/unit/db/dialer/test_cloudsql_alloydb.py
estimated_loc: 170
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: cloud-common-py
    resource: repo:src/py/vertebra/db/cloud/_common.py::_read_credential_response
    title: "Shared cloud credential HTTP and token cache helpers"
  - id: cloud-azure-py
    resource: repo:src/py/vertebra/db/cloud/azure.py::AzureEntraTokenProvider
    title: "Azure Entra ID token provider"
  - id: cloud-gcp-py
    resource: repo:src/py/vertebra/db/cloud/gcp.py::AsyncCloudSQLDialer
    title: "Async Cloud SQL and AlloyDB dialers"
tags:
  - cloud-auth
  - dialers
  - bugfix
completed_at: 2026-12-16T20:12:02Z
blocked_reason: null
---

# Task ch07:t03 — Align cloud token refresh, metadata retries, and dialer timeouts (#485)

## Objective & Scope Boundary

Align credential endpoint retry behavior, token cache refresh margins, and sync/async dialer option parity across `src/py/vertebra/db/cloud/{_common.py, azure.py, gcp.py}`[^cloud-common-py][^cloud-azure-py][^cloud-gcp-py]. Covers GitHub issue `#485` only.

## Bounded Read Manifest

- `src/py/vertebra/db/cloud/_common.py:189-335` (`TokenSnapshot`, `_TokenCacheSlot`, `_resolve_snapshot_sync`, `_resolve_snapshot_async`)
- `src/py/vertebra/db/cloud/_common.py:482-505` (`_read_credential_response`)
- `src/py/vertebra/db/cloud/azure.py:105-245` and `595-630` (`AzureEntraTokenProvider`, `_execute_entra_token_request`)
- `src/py/vertebra/db/cloud/gcp.py:445-486` and `735-759` (`AsyncAlloyDBDialer.connect`, `AsyncCloudSQLDialer.connect`)

## Contracts & Edge Cases

- **Metadata endpoint retries (`_common.py`)**: Retry transient HTTP responses (`429`, `500`, `502`, `503`, `504` on idempotent GET/PUT token metadata calls and explicit safe STS/Entra token requests) and transient `URLError`/`TimeoutError` in `_read_credential_response` (up to 2 retries with jittered backoff). Keep refusing redirects (`_RefuseRedirectHandler`) and body sizes above 1 MiB immediately without retrying.
- **Short-TTL refresh skew (`_common.py`, `azure.py`)**: Add `issued_at: float | None = None` to `TokenSnapshot` (populated on mint or defaulted to `now` once inside `_TokenCacheSlot.store(snapshot, now=now)`). In `_TokenCacheSlot.fresh_token(now, refresh_margin_seconds)`, compute the snapshot's initial lifetime `initial_ttl = max(0.0, snap.expires_at - snap.issued_at)` (falling back to `refresh_margin_seconds` when `issued_at is None`), clamp `effective_margin = min(refresh_margin_seconds, initial_ttl * 0.5)`, and treat the token as fresh while `now + effective_margin < snap.expires_at`. Computing the clamped margin from `issued_at` (or storing a fixed `refresh_after` timestamp at `store` time) preserves early refresh at half-life for short-lived tokens (for instance `expires_in=60` with default `refresh_margin_seconds=120`) without refetching on every query or deferring refresh until expiry.
- **Async dialer `timeout` parity (`gcp.py`)**: Add `timeout: float = 10.0` to `AsyncAlloyDBDialer.connect` and `AsyncCloudSQLDialer.connect`, wrapping `asyncio.open_connection(...)` (and AlloyDB metadata frame exchange) in `asyncio.timeout(timeout)` to match `SyncAlloyDBDialer.connect`, `SyncCloudSQLDialer.connect`, and `_AsyncTokenDialerMixin.connect`.

## Test Matrix

- Extend `test_cloud_auth.py`, `test_azure.py`, and `test_cloudsql_alloydb.py` with `@pytest.mark.parametrize`:
  - Transient HTTP `503`/`429` retry success and `400`/`401`/redirect fail-fast across AWS, Azure, and shared `_read_credential_response`.
  - Short-TTL (`expires_in=60`) caching behavior in `AzureEntraTokenProvider` without redundant fetches before half-life.
  - `AsyncCloudSQLDialer.connect(..., timeout=...)` and `AsyncAlloyDBDialer.connect(..., timeout=...)` timeout enforcement and signature parity with sync dialers.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/cloud/_common.py src/py/vertebra/db/cloud/azure.py src/py/vertebra/db/cloud/gcp.py src/py/tests/unit/db/driver/test_cloud_auth.py src/py/tests/unit/db/dialer/test_azure.py src/py/tests/unit/db/dialer/test_cloudsql_alloydb.py && uv run --no-sync mypy src/py/vertebra/db/cloud/_common.py src/py/vertebra/db/cloud/azure.py src/py/vertebra/db/cloud/gcp.py && uv run --no-sync pytest src/py/tests/unit/db/driver/test_cloud_auth.py src/py/tests/unit/db/dialer/test_azure.py src/py/tests/unit/db/dialer/test_cloudsql_alloydb.py -q --tb=short
```

## Acceptance Criteria

- Issue `#485` criteria pass: metadata retries, short-TTL skew handling, error classification, and sync/async dialer timeout parity pass across AWS, Google Cloud, and Azure tests.
