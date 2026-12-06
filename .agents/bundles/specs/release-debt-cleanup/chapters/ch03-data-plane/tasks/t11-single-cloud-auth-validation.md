---
type: Task
id: "ch03-data-plane:t11"
chapter_id: ch03-data-plane
title: "Validate cloud tokens in one layer"
description: "Keep awaitable and type checks on user signers and fetchers, delete the re-checks in _resolve_snapshot_sync and _resolve_snapshot_async, and share the close-coroutine idiom."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/driver/_cloud_auth.py::_BaseAwsSigV4TokenProvider"
  - "src/py/vertebra/db/driver/_cloud_auth.py::AzureEntraTokenProvider"
  - "src/py/vertebra/db/driver/_cloud_auth.py::_resolve_snapshot_sync"
  - "src/py/vertebra/db/driver/_cloud_auth.py::_resolve_snapshot_async"
  - "src/py/vertebra/db/driver/_cloud_auth.py::_invoke_custom_signer"
files:
  - src/py/vertebra/db/driver/_cloud_auth.py
tests:
  - src/py/tests/unit/db/test_cloud_dialers.py
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
estimated_loc: 70
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: 00e9f21a
last_reviewed_commit: null
verification_evidence: "single-layer cloud token validation + _reject_awaitable, 395 passed, ruff/mypy/pyright 0 errors"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: 00e9f21a
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: cloud-auth
    resource: src/py/vertebra/db/driver/_cloud_auth.py
    title: "Database cloud token providers"
tags:
  - cloud-auth
  - over-checking
---

# Validate cloud tokens in one layer

## Objective & Scope Boundary

Validate token results once, where user callables return them (scout finding 5)[^scout][^cloud-auth]. Class: `equivalent`.

## Bounded Read Manifest

- `_BaseAwsSigV4TokenProvider._acquire_sync` and `AzureEntraTokenProvider._acquire_sync`: awaitable rejection after user `signer`/`fetcher` calls.
- `_resolve_snapshot_sync` and `_resolve_snapshot_async`: `inspect.isawaitable(raw)` and `isinstance(raw, TokenSnapshot)` on `fetch_fn` results.
- Every caller of `_resolve_snapshot_sync`/`_resolve_snapshot_async`, to confirm `fetch_fn` is always our own `_acquire_sync`/`_acquire_async`.

## Contracts & Edge Cases

- Keep the checks right after user callables: `_invoke_custom_signer`, `signer`, and `fetcher` results. These are user-callback boundaries (keep list).
- If every `fetch_fn` passed to `_resolve_snapshot_sync` is our own method returning `TokenSnapshot`, delete the awaitable branch and the `isinstance` check there. In `_resolve_snapshot_async`, `await` the result when `fetch_fn` is our async method; delete the `isinstance` check.
- If any `fetch_fn` is user-supplied, keep that function's checks and record the caller.
- Add one private function `_reject_awaitable(raw: object, msg: str) -> None` that closes a coroutine and raises `ImproperConfigurationError`. Use it at each remaining site.
- Keep bool and int range checks on provider config fields.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Async signer in `resolve_sync` | Coroutine signer | Coroutine closed, `ImproperConfigurationError` with the same text. |
| Cached token fresh | Second resolve within margin | No refetch. |
| Force refresh | `force_refresh=True` | Refetch once. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_cloud_dialers.py src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- `grep -c "close_coro" src/py/vertebra/db/driver/_cloud_auth.py` returns `0` outside `_reject_awaitable`.
- `_resolve_snapshot_sync` contains no `isinstance` check.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^cloud-auth]: `src/py/vertebra/db/driver/_cloud_auth.py` — Database cloud token providers.
