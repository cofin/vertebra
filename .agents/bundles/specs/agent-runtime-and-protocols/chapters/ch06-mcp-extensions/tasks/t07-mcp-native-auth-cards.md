---
type: Task
id: agent-runtime-and-protocols:ch06-mcp-extensions:t07
chapter_id: ch06-mcp-extensions
title: Native MCP endpoints, authorization and Server Cards
description: Native MCP endpoints, authorization and Server Cards with native verification.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: [agent-runtime-and-protocols:ch06-mcp-extensions:t01, agent-runtime-and-protocols:ch06-mcp-extensions:t03]
read_set: [src/py/vertebra/agent/mcp/models.py, src/py/vertebra/agent/mcp/service.py]
files: [src/py/vertebra/agent/mcp/routes.py, src/py/vertebra/agent/mcp/server_card.py, src/py/vertebra/agent/mcp/auth.py, src/py/vertebra/agent/plugin.py]
tests: [src/py/tests/unit/agent/test_mcp_native_mount.py, src/py/tests/unit/agent/test_mcp_auth_extensions.py]
estimated_loc: 550
plan_revision: 2
plan_commit: f0075cc4
claimed_by: null
claimed_at: null
commit: 7be51554
last_verified_commit: 7be51554
last_verified_at: "2026-11-29T01:41:05.793788+00:00"
verification_evidence: "136 MCP focused/core/legacy/stream tests; Ruff, mypy, Pyright; legacy fixtures migrate in t09"
sources:
  - id: published-mcp
    resource: https://modelcontextprotocol.io/specification/2026-07-28
    title: MCP 2026-07-28 specification
tags: [agent, mcp, tests]
---
# Native MCP endpoints, authorization and Server Cards

## Objective & Scope Boundary

Implement the task's native MCP surface with explicit protocol and feature admission. [^published-mcp]

## Bounded Read Manifest

Read the chapter's pinned source table and the existing source and tests in the worksheet. [^published-mcp]

## Contracts & Edge Cases

Split into independent code owners if useful. Native mount/Card owns `mcp/routes.py`, new `mcp/server_card.py`, native MCP part of `agent/plugin.py`, and `test_mcp_native_mount.py`. Auth owns new `mcp/auth.py` and `test_mcp_auth_extensions.py`. Mount `POST /mcp` natively with actual peer/scheme/header context and configured application resolver; reuse A2A native eager-dispatch boundary approach for asynchronous MCP policies. Carry explicit configured public URLs into a typed Beta Server Card, bind `<configured MCP endpoint>/server-card` and optionally `/.well-known/ai-catalog.json`; use upstream static shape and media types, ETag, caching and CORS. Never put dynamic operations, private headers/credentials, or internal capabilities in a published Server Card. Keep existing Vertebra `/.well-known/mcp.json` independent. Test custom origin/path, missing opt-in, ETag/304, cross-principal no-leak and protocol/gating parity through dispatched native routes.

Auth binds existing app-owned issuer/resource validation to the two stable HTTP extensions, `io.modelcontextprotocol/oauth-client-credentials` and `io.modelcontextprotocol/enterprise-managed-authorization`. Expose standards-backed protected-resource and authorization-server metadata/challenges and obtain verified credentials through injected transport/providers. Client credentials uses pre-registration, valid token endpoint auth methods and scoped JWT/private-key or secret-backed injected credentials. Enterprise-Managed uses the pinned issuer trust/token-exchange ID-JAG flow; isolate client credentials by issuer, no raw token passthrough, validate audience, expiry, scope, and issuer, and fail closed on metadata/redirect-issuer mismatch. Configure separately; use fake IdP/token endpoints and local signed tokens, no live secrets. Preview resource and requested scopes and use limited cache TTLs. Test 401/403, step-up, wrong resource/issuer/token, unavailable auth profile, separation of principals, and redacted telemetry.

## Test Matrix

Cover the task's real API, negotiated or disabled behavior, and negative cases specified above.

## Verification

```sh
.venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_mcp_native_mount.py src/py/tests/unit/agent/test_mcp_auth_extensions.py
```

## Acceptance Criteria

The bounded public contract passes the chapter gate. Advertised capabilities match implemented and enabled operations.

[^published-mcp]: [MCP 2026-07-28 specification](https://modelcontextprotocol.io/specification/2026-07-28).
