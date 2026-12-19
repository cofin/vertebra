---
type: Task
id: "ch07:t06"
chapter_id: ch07-subdomains-storage-cache-embeddings
title: "Optimize auth JWKS, local Bearer, memory store indexes, API-key flush, and OAuth locks"
description: "Cache Apple webhook JWKSVerifier, remove duplicate LocalBearerIdentityResolver epoch RTT, index MemoryMFAStore/MemoryMFALoginChallengeStore/MemoryOAuthAccountStore with bounded expiry, fix BufferedAPIKeyUsage.flush race and OAuth multi-loop locks, and trim -880 LOC."
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on:
  - "ch07:t04"
read_set:
  - src/py/vertebra/framework/auth/_common.py
  - src/py/vertebra/framework/auth/oauth.py
  - src/py/vertebra/framework/auth/local.py
  - src/py/vertebra/framework/auth/mfa.py
  - src/py/vertebra/framework/auth/api_keys.py
  - src/py/vertebra/framework/auth/passkeys.py
  - src/py/vertebra/framework/auth/oauth_accounts/memory.py
  - src/py/vertebra/framework/auth/oauth_accounts/services.py
  - src/py/vertebra/framework/auth/accounts/memory.py
files:
  - src/py/vertebra/framework/auth/_common.py
  - src/py/vertebra/framework/auth/oauth.py
  - src/py/vertebra/framework/auth/local.py
  - src/py/vertebra/framework/auth/mfa.py
  - src/py/vertebra/framework/auth/api_keys.py
  - src/py/vertebra/framework/auth/passkeys.py
  - src/py/vertebra/framework/auth/oauth_accounts/memory.py
  - src/py/vertebra/framework/auth/oauth_accounts/services.py
  - src/py/vertebra/framework/auth/accounts/memory.py
tests:
  - src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py
  - src/py/tests/unit/framework/auth/test_oauth_accounts.py
  - src/py/tests/unit/framework/test_oauth_pkce.py
  - src/py/tests/unit/framework/test_passkeys.py
estimated_loc: -880
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T21:00:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: auth-oauth
    resource: repo:src/py/vertebra/framework/auth/oauth.py::verify_apple_notification
    title: "Uncached Apple webhook JWKSVerifier constructed per call"
  - id: auth-local
    resource: repo:src/py/vertebra/framework/auth/local.py::LocalBearerIdentityResolver
    title: "Duplicate current_epoch RTT when epoch_store is accounts"
  - id: auth-mfa
    resource: repo:src/py/vertebra/framework/auth/mfa.py::MemoryMFALoginChallengeStore
    title: "O(N) unindexed challenge/method scans and unbounded challenge retention"
  - id: auth-apikeys
    resource: repo:src/py/vertebra/framework/auth/api_keys.py::BufferedAPIKeyUsage
    title: "Concurrent flush duplicate-write and sink-failure loss race"
  - id: auth-oauth-mem
    resource: repo:src/py/vertebra/framework/auth/oauth_accounts/memory.py::MemoryOAuthAccountStore
    title: "Linear scans over _links on unlink, get_tokens, and login provisioning"
  - id: auth-oauth-svc
    resource: repo:src/py/vertebra/framework/auth/oauth_accounts/services.py::_RefreshLockEntry
    title: "Bare asyncio.Lock shared across event loops"
tags:
  - auth
  - oauth
  - mfa
  - api-keys
  - concurrency
---

# ch07:t06 — Optimize auth JWKS, local Bearer, memory store indexes, API-key flush, and OAuth locks

## Objective & Scope Boundary

Fix critical concurrency races, eliminate redundant network RTTs and O(N) in-memory scans, and consolidate duplicated validation/helper boilerplate (`~-880` LOC) across `framework/auth/`.

- **Apple webhook JWKS caching (`oauth.py`)**[^auth-oauth]:
  - Cache `JWKSVerifier` instances in a bounded, lock-protected module cache keyed by `(jwks_uri, allowed_audiences, validated_algs, skew)` when `http_client is None` (leveraging `ch07:t04`'s loop-safe `JWKSVerifier` lock), avoiding a fresh JWKS HTTP fetch and client teardown on every webhook call. Keep closing ephemeral verifiers when callers supply a custom `http_client`.
- **Single-RTT `LocalBearerIdentityResolver` (`local.py`)**[^auth-local]:
  - When `self._epoch_store is self._accounts` (the default when `accounts` implements `SecurityEpochStore`), skip the duplicate `await self._epoch_store.current_epoch(subject)` RTT because `account.security_epoch != token_epoch` was just verified from the authoritative `await self._accounts.get_by_id(subject)` record. Keep the explicit `current_epoch()` call whenever a separate `epoch_store` instance is injected.
- **Indexed auth memory stores & bounded expiry (`mfa.py`, `oauth_accounts/memory.py`, `accounts/memory.py`)**[^auth-mfa][^auth-oauth-mem]:
  - `MemoryMFAStore`: maintain `_methods_by_account: dict[str, set[str]]` index for O(1) `list_totp_methods(account_id)` and prune expired `_enrollments` lazily via an expiry heap/cap.
  - `MemoryMFALoginChallengeStore`: index challenges directly by `challenge_digest` (still validating match via `hmac.compare_digest` after O(1) dict lookup to keep timing properties) and bound/prune expired challenges via expiry heap + optional `max_challenges` cap so expired challenges never leak memory.
  - `MemoryOAuthAccountStore`: add `_by_account_provider_subject: dict[tuple[str, str, str], str]` and `_account_ids: set[str]` indexes so `_find_link_locked`, `unlink`, `get_tokens`, `replace_tokens`, `discard_tokens`, and `login` provisioning run in O(1) without scanning all `_links`.
- **`BufferedAPIKeyUsage.flush()` race fix (`api_keys.py`)**[^auth-apikeys]:
  - Serialize concurrent `flush()` calls per running event loop using a loop-safe `asyncio.Lock` so two concurrent flushes never duplicate `sink.record()` calls for the same `key_id`.
  - Pop/claim pending entries atomically (or retain failed observations without popping on sink exception unless superseded by a newer `observe()` timestamp) so sink failures do not silently drop observations and concurrent `observe()` calls during an in-flight `await self._sink.record()` are never overwritten or lost.
- **OAuth multi-loop lock safety (`oauth_accounts/services.py`, `oauth.py`)**[^auth-oauth-svc]:
  - Scope `_RefreshLockEntry` locks in `oauth_accounts/services.py` (and any cached async locks in `oauth.py`) per `asyncio.AbstractEventLoop` so multi-loop callers never hit cross-loop `RuntimeError`.
- **Non-breaking auth cleanup (`_common.py`, `local.py`, `mfa.py`, `api_keys.py`, `passkeys.py`, `oauth.py`)**:
  - Centralize duplicated `_is_strict_text`, `_aware_utc`, `_utc_now`, `_new_event_id`, `_encode_segment`/`_decode_segment`, and common audit-event helpers in `auth/_common.py`, trimming `~-880` LOC without altering public exports.

Out of scope: `framework/security/` (`t04`, `t05`).

## Bounded Read Manifest

- `src/py/vertebra/framework/auth/_common.py`
- `src/py/vertebra/framework/auth/oauth.py`
- `src/py/vertebra/framework/auth/local.py`
- `src/py/vertebra/framework/auth/mfa.py`
- `src/py/vertebra/framework/auth/api_keys.py`
- `src/py/vertebra/framework/auth/passkeys.py`
- `src/py/vertebra/framework/auth/oauth_accounts/memory.py`
- `src/py/vertebra/framework/auth/oauth_accounts/services.py`
- `src/py/vertebra/framework/auth/accounts/memory.py`

## Contracts & Edge Cases

- **Apple webhook cache safety**: Only cache verifiers when `http_client is None` and `jwks_keys is None`; custom injected `http_client` instances in unit tests still bypass the shared cache so test fakes are honored without cross-test pollution.
- **LocalBearerIdentityResolver separate epoch store**: If `epoch_store` is explicitly passed and `epoch_store is not accounts`, `current_epoch(subject)` MUST still be awaited and fail closed on exception (`VerificationUnavailable`).
- **BufferedAPIKeyUsage error retention**: If `sink.record()` raises for `key_id`, keep the observation in `_pending` (preserving any newer timestamp written concurrently by `observe()`), log the exception, and do not increment `flushed`. If `sink.record()` succeeds and a newer timestamp arrived during `await`, keep the newer timestamp pending for the next flush.
- **MemoryMFALoginChallengeStore single-use guarantee**: Consuming a valid or expired challenge always burns it atomically under `self._lock`; replaying the same digest returns `None`.
- **Passkeys & OAuth public contracts**: Preserve every public struct, exception, and method signature in `passkeys.py` and `oauth.py`.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
|---|---|---|
| Cached Apple webhook JWKS | Call `verify_apple_notification` twice with default client (mocked fetch) across two loops | JWKS endpoint fetched once; second call reuses cached verifier |
| LocalBearerIdentityResolver single RTT | Spy `accounts.current_epoch` when `epoch_store=None` vs distinct `epoch_store` | Zero `current_epoch` calls when `epoch_store is accounts`; called when separate `epoch_store` is supplied |
| Indexed MFA & OAuth account stores | 1,000 accounts/challenges in `MemoryMFAStore`, `MemoryMFALoginChallengeStore`, `MemoryOAuthAccountStore` | O(1) lookup, unlink, and `list_totp_methods`; expired challenges pruned automatically |
| `BufferedAPIKeyUsage.flush()` race | Two concurrent `flush()` calls + concurrent `observe()` + transient sink exception | Zero duplicate writes; failed observation retained; newer concurrent `observe()` preserved |
| OAuth multi-loop refresh lock | Refresh same account link across two sequential `asyncio.run()` loops | Succeeds without cross-loop `RuntimeError` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/auth
uv run --no-sync mypy src/py/vertebra/framework/auth
uv run --no-sync pytest src/py/tests/unit/framework/auth/test_local_accounts_mfa_api_keys.py src/py/tests/unit/framework/auth/test_oauth_accounts.py src/py/tests/unit/framework/test_oauth_pkce.py src/py/tests/unit/framework/test_passkeys.py -q --tb=short
```

## Acceptance Criteria

- [ ] `verify_apple_notification` and `verify_apple_notification_sync` cache `JWKSVerifier` instances when no custom HTTP client is supplied.
- [ ] `LocalBearerIdentityResolver` eliminates the redundant `current_epoch()` RTT when `epoch_store is accounts`.
- [ ] `MemoryMFAStore`, `MemoryMFALoginChallengeStore`, and `MemoryOAuthAccountStore` use O(1) indexes and bounded expiration.
- [ ] `BufferedAPIKeyUsage.flush()` prevents duplicate concurrent flushes and preserves observations across sink failures and concurrent `observe()` calls.
- [ ] OAuth refresh locks are event-loop safe, `framework/auth/` drops by ~`-880` LOC, and Ruff, Mypy, and all 4 auth test suites pass.

[^auth-oauth]: `repo:src/py/vertebra/framework/auth/oauth.py::verify_apple_notification`
[^auth-local]: `repo:src/py/vertebra/framework/auth/local.py::LocalBearerIdentityResolver`
[^auth-mfa]: `repo:src/py/vertebra/framework/auth/mfa.py::MemoryMFALoginChallengeStore`
[^auth-apikeys]: `repo:src/py/vertebra/framework/auth/api_keys.py::BufferedAPIKeyUsage`
[^auth-oauth-mem]: `repo:src/py/vertebra/framework/auth/oauth_accounts/memory.py::MemoryOAuthAccountStore`
[^auth-oauth-svc]: `repo:src/py/vertebra/framework/auth/oauth_accounts/services.py::_RefreshLockEntry`
