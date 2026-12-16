---
type: Task
id: "ch02:t03"
chapter_id: ch02-agent-protocols
title: "Persist OAuthProxy clients, codes, and tokens in a shared store (#444)"
description: "Add shared cache store support to OAuthProxyConfig and OAuthProxy for dynamic clients, pending auth transactions, single-use authorization codes, opaque tokens, and revocation."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/agent/mcp/oauth_proxy/models.py:172-254"
  - "src/py/vertebra/agent/mcp/oauth_proxy/proxy.py:84-137"
  - "src/py/vertebra/agent/mcp/oauth_proxy/proxy.py:325-365"
  - "src/py/vertebra/agent/mcp/oauth_proxy/proxy.py:519-560"
  - "src/py/vertebra/agent/mcp/oauth_proxy/proxy.py:680-865"
  - "src/py/vertebra/agent/mcp/oauth_proxy/proxy.py:943-1017"
  - "src/py/vertebra/agent/mcp/oauth_proxy/oidc.py:33-65"
  - "src/py/tests/unit/agent/mcp/test_oauth_proxy.py::test_dcr_registration_metadata_and_redirect_allowlist"
files:
  - src/py/vertebra/agent/mcp/oauth_proxy/models.py
  - src/py/vertebra/agent/mcp/oauth_proxy/proxy.py
  - src/py/vertebra/agent/mcp/oauth_proxy/oidc.py
tests:
  - src/py/tests/unit/agent/mcp/test_oauth_proxy.py
estimated_loc: 230
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: oauth-models
    resource: repo:src/py/vertebra/agent/mcp/oauth_proxy/models.py::OAuthProxyConfig
    title: "OAuthProxy configuration and token records"
  - id: oauth-proxy
    resource: repo:src/py/vertebra/agent/mcp/oauth_proxy/proxy.py::OAuthProxy
    title: "OAuthProxy token and registration endpoints"
tags:
  - mcp
  - oauth
  - cache
completed_at: 2026-12-16T00:50:41Z
blocked_reason: null
---

# Task ch02:t03 — Persist OAuthProxy clients, codes, and tokens in a shared store (#444)

## Objective & Scope Boundary

Support `SyncCacheStore`, `AsyncCacheStore`, or `cache_url` persistence in `OAuthProxy`[^oauth-proxy] and `OAuthProxyConfig`[^oauth-models] for dynamically registered clients, pending transactions, single-use authorization codes, opaque access tokens, and refresh tokens across workers, with token revocation support. Covers GitHub issue `#444` only.

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/oauth_proxy/models.py:172-254` (`OAuthProxyConfig`, `OIDCProxyConfig`)
- `src/py/vertebra/agent/mcp/oauth_proxy/proxy.py:84-137` (`OAuthProxy.__init__` and local dicts)
- `src/py/vertebra/agent/mcp/oauth_proxy/proxy.py:325-365` (`verify_token`)
- `src/py/vertebra/agent/mcp/oauth_proxy/proxy.py:519-560` (`_handle_register`)
- `src/py/vertebra/agent/mcp/oauth_proxy/proxy.py:680-865` (`_handle_authorize`, `_handle_callback`, `_exchange_authorization_code`, `_exchange_refresh_token`)
- `src/py/vertebra/agent/mcp/oauth_proxy/proxy.py:943-1017` (`_issue_proxy_tokens`)
- `src/py/vertebra/agent/mcp/oauth_proxy/oidc.py:33-65` (`OIDCProxy.__init__`)
- `src/py/tests/unit/agent/mcp/test_oauth_proxy.py::test_dcr_registration_metadata_and_redirect_allowlist`

## Contracts & Edge Cases

- In `OAuthProxyConfig` and `OIDCProxyConfig` (`models.py`), add `cache_url: str | None = None` (validated via `parse_url_scheme` and forwarded in `OIDCProxyConfig.to_proxy_config`).
- In `OAuthProxy.__init__` (`proxy.py`), add keyword `cache_store: SyncCacheStore | AsyncCacheStore | None = None` and `cache_key_prefix: str = "vtb:oauth:"`. When `cache_store` is `None` and `config.cache_url` is set, construct an owned `SyncCacheStore(config.cache_url, key_prefix=cache_key_prefix)` so synchronous `verify_token` works out of the box. Add an idempotent `async def aclose(self) -> None` on `OAuthProxy` that closes any owned cache store (`close()` on `SyncCacheStore`, `await aclose()` if an owned async store is ever attached).
- In `OIDCProxy.__init__` (`oidc.py`), accept and forward `cache_store: SyncCacheStore | AsyncCacheStore | None = None` and `cache_key_prefix: str = "vtb:oauth:"` to `super().__init__(...)`.
- Convert private `_handle_register` and `_issue_proxy_tokens` (called only from async handlers `handle_http`, `_exchange_authorization_code`, and `_exchange_refresh_token`) to `async def` so both `SyncCacheStore` and injected `AsyncCacheStore` work across all HTTP endpoints.
- Store serialized records under prefixed SHA-256 keys (`client:{digest}`, `tx:{digest}`, `code:{digest}`, `at:{digest}`, `rt:{digest}`) with exact TTLs (`code_ttl_seconds`, `access_token_ttl_seconds`, `refresh_token_ttl_seconds`), using `resolve_relative_key_prefix` to avoid double-prefixing.
- Enforce atomic single-use consumption of `tx`, `code`, and `rt` via `SyncCacheStore.add` / `AsyncCacheStore.add` on a sentinel claim key (`{kind}:{digest}:consumed`, `b"1"`, with the record's remaining TTL) without `getattr` probing or `getdel`/`pop`: only the winning consumer whose `add(...)` returns `True` proceeds, then deletes the record key best-effort; concurrent replay across two `OAuthProxy` instances fails with `invalid_grant`.
- Keep synchronous `verify_token(self, token: str) -> AuthenticatedPrincipal` reading shared `at:{digest}` when backed by `SyncCacheStore` (raising `ImproperConfigurationError` directing callers to `verify_token_async` if backed by an `AsyncCacheStore`), and add `async def verify_token_async(self, token: str) -> AuthenticatedPrincipal` supporting both `SyncCacheStore` and `AsyncCacheStore`.
- Add `async def revoke_token(self, token: str) -> bool` removing `at:{digest}` and `rt:{digest}` from the active store so revoked access or refresh tokens fail `verify_token` / `verify_token_async` across workers.

## Test Matrix

- Extend `src/py/tests/unit/agent/mcp/test_oauth_proxy.py` with tests verifying:
  - Two `OAuthProxy` instances sharing a `SyncCacheStore` / `AsyncCacheStore` complete DCR registration on proxy A, authorize/callback on proxy A, token exchange on proxy B, and token verification/refresh on proxy B.
  - Concurrent authorization code exchange across two instances allows at most one success and rejects replay with `invalid_grant`.
  - `revoke_token` removes opaque access and refresh tokens across both instances.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/mcp/oauth_proxy/models.py src/py/vertebra/agent/mcp/oauth_proxy/proxy.py src/py/vertebra/agent/mcp/oauth_proxy/oidc.py src/py/tests/unit/agent/mcp/test_oauth_proxy.py && uv run --no-sync mypy src/py/vertebra/agent/mcp/oauth_proxy/models.py src/py/vertebra/agent/mcp/oauth_proxy/proxy.py src/py/vertebra/agent/mcp/oauth_proxy/oidc.py src/py/tests/unit/agent/mcp/test_oauth_proxy.py && uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_oauth_proxy.py -q --tb=short
```

## Acceptance Criteria

- Issue `#444` criteria pass: multi-instance registration, authorize, single-use atomic code consumption, token verification, refresh, and revocation all succeed via shared cache store while `cache_url=None` preserves in-memory behavior.
- `ruff`, `mypy`, and `test_oauth_proxy.py` pass with zero errors.
