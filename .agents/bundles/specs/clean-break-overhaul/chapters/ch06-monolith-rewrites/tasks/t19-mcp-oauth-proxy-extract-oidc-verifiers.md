---
type: Task
id: "ch06:t19"
chapter_id: ch06-monolith-rewrites
title: "Extract agent/mcp/oauth_proxy/{oidc,verifiers}.py from oauth_proxy/proxy.py"
description: "Extract OIDCProxy into oidc.py and IntrospectionTokenVerifier plus OAuthPKCETokenProvider into verifiers.py, leaving OAuthProxy focused in proxy.py."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t18"
read_set:
  - "src/py/vertebra/agent/mcp/oauth_proxy/proxy.py::OIDCProxy"
  - "src/py/vertebra/agent/mcp/oauth_proxy/proxy.py::IntrospectionTokenVerifier"
  - "src/py/vertebra/agent/mcp/oauth_proxy/proxy.py::OAuthPKCETokenProvider"
files:
  - src/py/vertebra/agent/mcp/oauth_proxy/proxy.py
  - src/py/vertebra/agent/mcp/oauth_proxy/oidc.py
  - src/py/vertebra/agent/mcp/oauth_proxy/verifiers.py
  - src/py/vertebra/agent/mcp/oauth_proxy/__init__.py
tests:
  - src/py/tests/unit/agent/mcp/test_oauth_proxy.py
estimated_loc: 220
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: mcp-oauth-proxy
    resource: "repo:src/py/vertebra/agent/mcp/oauth_proxy.py::OIDCProxy"
    title: "OIDC discovery proxy and token verifiers"
tags:
  - refactoring
  - python
  - mcp
  - modularity
---

# Task ch06:t19 — Extract agent/mcp/oauth_proxy/{oidc,verifiers}.py from oauth_proxy/proxy.py

## Objective & Scope Boundary

Finish splitting `src/py/vertebra/agent/mcp/oauth_proxy/` by moving `OIDCProxy` into `oidc.py` and `IntrospectionTokenVerifier` plus `OAuthPKCETokenProvider` into `verifiers.py`, leaving `OAuthProxy` alone in `proxy.py`[^mcp-oauth-proxy].

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/oauth_proxy/proxy.py::OIDCProxy` — OIDC Discovery 1.0 subclass over `OAuthProxy`.
- `src/py/vertebra/agent/mcp/oauth_proxy/proxy.py::IntrospectionTokenVerifier` — RFC 7662 opaque token verifier.
- `src/py/vertebra/agent/mcp/oauth_proxy/proxy.py::OAuthPKCETokenProvider` — client-side PKCE S256 token provider.

## Contracts & Edge Cases

- `src/py/vertebra/agent/mcp/oauth_proxy/oidc.py`:
  - Own `OIDCProxy` subclassing `OAuthProxy` from `proxy.py`, `__all__ = ("OIDCProxy",)`.
- `src/py/vertebra/agent/mcp/oauth_proxy/verifiers.py`:
  - Own `IntrospectionTokenVerifier` and `OAuthPKCETokenProvider`, `__all__ = ("IntrospectionTokenVerifier", "OAuthPKCETokenProvider")`.
- `src/py/vertebra/agent/mcp/oauth_proxy/proxy.py`:
  - Retain only `OAuthProxy` with `__all__ = ("OAuthProxy",)`.
- `src/py/vertebra/agent/mcp/oauth_proxy/__init__.py`:
  - Re-export all 14 public symbols from `models`, `proxy`, `oidc`, and `verifiers`.
- Zero inline `#` comments across all four files.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Package submodule layout | Verify `models.py`, `proxy.py`, `oidc.py`, `verifiers.py`, `__init__.py` | Clean acyclic imports with exact public `__all__` |
| OAuth proxy test suite | Run `test_oauth_proxy.py` | All tests pass |
| Static checks | Run `ruff check`, `mypy`, and `pyright` on `agent/mcp/oauth_proxy/` | Zero errors |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/mcp/oauth_proxy/
uv run --no-sync mypy src/py/vertebra/agent/mcp/oauth_proxy/
uv run --no-sync pyright src/py/vertebra/agent/mcp/oauth_proxy/
uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_oauth_proxy.py -q --tb=short
```

## Acceptance Criteria

- `agent/mcp/oauth_proxy/` exposes `models.py`, `proxy.py`, `oidc.py`, `verifiers.py`, and `__init__.py`.
- All 14 public exports remain identical and all static checks plus `test_oauth_proxy.py` pass.
