---
type: Task
id: "ch06:t18"
chapter_id: ch06-monolith-rewrites
title: "Convert agent/mcp/oauth_proxy.py into oauth_proxy/{__init__,models,proxy}.py"
description: "Convert agent/mcp/oauth_proxy.py into a same-name package by extracting PKCE, config/record models, and URL/SSRF/ASGI helpers into models.py, normalizing __all__ to a sorted tuple, and retargeting test_oauth_proxy.py ensure_module monkeypatch to oauth_proxy.models."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t09"
read_set:
  - "src/py/vertebra/agent/mcp/oauth_proxy.py:35-455"
  - "src/py/vertebra/agent/mcp/oauth_proxy.py:2208-2565"
  - "src/py/tests/unit/agent/mcp/test_oauth_proxy.py:618-632"
files:
  - src/py/vertebra/agent/mcp/oauth_proxy.py
  - src/py/vertebra/agent/mcp/oauth_proxy/__init__.py
  - src/py/vertebra/agent/mcp/oauth_proxy/models.py
  - src/py/vertebra/agent/mcp/oauth_proxy/proxy.py
tests:
  - src/py/tests/unit/agent/mcp/test_oauth_proxy.py
estimated_loc: 245
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: mcp-oauth-proxy
    resource: "repo:src/py/vertebra/agent/mcp/oauth_proxy.py::OAuthProxy"
    title: "MCP OAuth 2.1 and OIDC proxy monolith"
tags:
  - refactoring
  - python
  - mcp
  - modularity
---

# Task ch06:t18 — Convert agent/mcp/oauth_proxy.py into oauth_proxy/{__init__,models,proxy}.py

## Objective & Scope Boundary

Convert `src/py/vertebra/agent/mcp/oauth_proxy.py` into a same-name package `src/py/vertebra/agent/mcp/oauth_proxy/`[^mcp-oauth-proxy]. Extract PKCE primitives, config/token/record models, and URL/SSRF/JWT/ASGI helpers into `models.py`, place proxy/verifier classes temporarily in `proxy.py` (split further in `ch06:t19`), retarget `test_oauth_proxy.py`'s `ensure_module` patch to `oauth_proxy.models`, and delete `oauth_proxy.py`. Preserve `ch05` deduplicated SSRF IP guards and `ch06:t04` `vertebra.framework.app` imports.

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/oauth_proxy.py:35-455` — `__all__`, PKCE helpers, `RegisteredOAuthClient`, `OAuthProxyConfig`, `OIDCDiscoveryDocument`, `OIDCProxyConfig`, `PKCEAuthorizationRequest`, `OAuthTokenSet`, and internal record structs (`_AuthTransaction`, `_ProxyAuthCode`, `_AccessTokenRecord`, `_RefreshTokenRecord`).
- `src/py/vertebra/agent/mcp/oauth_proxy.py:2208-2565` — JWT loader (`ensure_module("jwt", ...)`), URL/SSRF/redirect validation, Basic auth, token parsing, and ASGI request/response/lifespan helpers.
- `src/py/tests/unit/agent/mcp/test_oauth_proxy.py:618-632` — `monkeypatch.setattr(oauth_proxy_mod, "ensure_module", _missing_jwt)` test.

## Contracts & Edge Cases

- `src/py/vertebra/agent/mcp/oauth_proxy/models.py`:
  - Own `PKCE_METHOD_S256`, `generate_pkce_verifier`, `derive_pkce_challenge`, `verify_pkce_s256`, `RegisteredOAuthClient`, `OAuthProxyConfig`, `OIDCDiscoveryDocument`, `OIDCProxyConfig`, `PKCEAuthorizationRequest`, `OAuthTokenSet`, `_AuthTransaction`, `_ProxyAuthCode`, `_AccessTokenRecord`, `_RefreshTokenRecord`, and shared URL/SSRF/JWT/ASGI helpers (including `_load_pyjwt` calling `ensure_module` and `ch05`'s shared SSRF IP guard).
- `src/py/vertebra/agent/mcp/oauth_proxy/proxy.py`:
  - Own `OAuthProxy` (and temporarily `OIDCProxy`, `IntrospectionTokenVerifier`, `OAuthPKCETokenProvider` until `ch06:t19`).
- `src/py/vertebra/agent/mcp/oauth_proxy/__init__.py`:
  - Re-export all 14 public symbols with a sorted `__all__` **tuple** (upgrading the legacy list).
- Update `src/py/tests/unit/agent/mcp/test_oauth_proxy.py:624`: retarget `monkeypatch.setattr(oauth_proxy_mod, "ensure_module", _missing_jwt)` to `vertebra.agent.mcp.oauth_proxy.models` (where `_load_pyjwt` invokes `ensure_module`).
- Delete `src/py/vertebra/agent/mcp/oauth_proxy.py`. Zero inline `#` comments.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Public export parity | Check `isinstance(oauth_proxy.__all__, tuple)` and all 14 exported names | Exact match |
| OAuth proxy suite and missing-JWT patch | Run `test_oauth_proxy.py` | All PKCE, DCR, CIMD, OIDC, missing-JWT, introspection, and proxy tests pass |
| Static checks | Run `ruff check`, `mypy`, and `pyright` on `agent/mcp/oauth_proxy/` | Zero errors |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/mcp/oauth_proxy/ src/py/tests/unit/agent/mcp/test_oauth_proxy.py
uv run --no-sync mypy src/py/vertebra/agent/mcp/oauth_proxy/
uv run --no-sync pyright src/py/vertebra/agent/mcp/oauth_proxy/
uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_oauth_proxy.py -q --tb=short
```

## Acceptance Criteria

- `agent/mcp/oauth_proxy.py` is deleted and replaced by `agent/mcp/oauth_proxy/{__init__,models,proxy}.py`.
- `__all__` is a sorted tuple matching all 14 public exports and `src/py/tests/unit/agent/mcp/test_oauth_proxy.py:624` patches `oauth_proxy.models.ensure_module`.
- All static checks and `test_oauth_proxy.py` pass.
