---
type: Task
id: "ch02-composition-client-and-oauth-proxy:t03"
chapter_id: ch02-composition-client-and-oauth-proxy
title: "Add OAuthProxy, OIDCProxy, RFC 7662 introspection, scope step-up, and client PKCE provider"
description: "Extend vertebra.agent.mcp.auth with OAuthProxy/OIDCProxy (DCR RFC 7591, CIMD, PKCE S256, redirect/SSRF guards), RFC 7662 token introspection, per-tool SEP-835 scope step-up challenges, and client Auth Code + PKCE provider with lazy optional oauth extra."
worksheet_format: full
status: stable
state: pending
priority: high
verification_strategy: behavior_tdd
depends_on:
  - ch02-composition-client-and-oauth-proxy:t02
read_set:
  - "src/py/vertebra/agent/mcp/auth.py:1-160"
  - "pyproject.toml:80-130"
files:
  - pyproject.toml
  - src/py/vertebra/agent/mcp/auth.py
  - src/py/vertebra/agent/mcp/oauth_proxy.py
  - src/py/vertebra/agent/mcp/routes.py
  - src/py/vertebra/agent/mcp/__init__.py
tests:
  - src/py/tests/unit/agent/mcp/test_oauth_proxy.py
estimated_loc: 280
plan_revision: 1
plan_commit: d9d180cf
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
completed_at: null
blocked_reason: null
sources:
  - id: src-mcp-auth
    resource: src/py/vertebra/agent/mcp/auth.py
    title: "MCPAuthPolicy"
tags:
  - mcp
  - oauth
  - security
---

# Task t03: Add OAuthProxy, OIDCProxy, RFC 7662 introspection, scope step-up, and client PKCE provider

## Objective & Scope Boundary

Add interactive OAuth 2.1 proxy support (`OAuthProxy`, `OIDCProxy`, DCR RFC 7591, CIMD, PKCE S256), RFC 7662 opaque token introspection, SEP-835 scope step-up challenges, and a client Auth Code + PKCE token provider with lazy optional `[oauth]` extra.

## Bounded Read Manifest

- `src/py/vertebra/agent/mcp/auth.py:1-160`: `MCPAuthPolicy`, `OAuthServerMetadata`, `MCPTokenProvider`.
- `pyproject.toml:80-130`: Optional extras declaration.

## Symbol & Signature Contracts

- Add `oauth = ["pyjwt[crypto]>=2.10.1"]` in `pyproject.toml` loaded lazily via `ensure_module("jwt", package="pyjwt", extra="oauth")`.
- Add `OAuthProxy`, `OIDCProxy`, `IntrospectionTokenVerifier`, and `OAuthPKCETokenProvider` in `src/py/vertebra/agent/mcp/oauth_proxy.py`.
- Emit HTTP `403` with `WWW-Authenticate: Bearer error="insufficient_scope", scope="..."` when per-tool scope requirements exceed caller scopes.

## Edge Cases & Error Semantics

- Enforce HTTPS-only upstream endpoints, strict redirect-URI allowlists, and PKCE S256-only code challenge verification.
- Never log raw access/refresh tokens or client secrets.

## Public-Seam Test Blueprint

- Add `src/py/tests/unit/agent/mcp/test_oauth_proxy.py` verifying DCR, CIMD, PKCE S256, redirect allowlist rejection, RFC 7662 introspection TTL cache, and SEP-835 403 step-up headers.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/mcp/test_oauth_proxy.py -q --tb=short
uv run --no-sync python tools/scripts/check_extras.py
uv run --no-sync python tools/scripts/check_package_metadata.py
```

## Acceptance Criteria

- [ ] `OAuthProxy`, `OIDCProxy`, `IntrospectionTokenVerifier`, and SEP-835 step-up pass unit tests.
- [ ] `check_extras.py` and `check_package_metadata.py` pass with lazy `oauth` extra.

## Notes & Discoveries

- Reuses existing `MCPAuthPolicy` RFC 9728 metadata and `AsyncHttpClient`.
