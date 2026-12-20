---
type: Task
id: "ch01:t03"
chapter_id: ch01-fixtures-and-test-doubles
title: "Build tests/_support/http.py and migrate server, agent, and security suites"
description: "Consolidate 8 server, agent, MCP, A2A, SSE, and security *_doubles.py modules into src/py/tests/_support/http.py, delete the retired modules, and migrate all 50 caller test files."
status: stable
state: completed
priority: high
verification_strategy: characterization
worksheet_format: compact
depends_on:
  - "ch01:t01"
read_set:
  - src/py/tests/unit/server/_server_doubles.py
  - src/py/tests/unit/agent/_doubles.py
  - src/py/tests/unit/agent/_cache_doubles.py
  - src/py/tests/unit/agent/a2a/_doubles.py
  - src/py/tests/unit/agent/core/_sse_doubles.py
  - src/py/tests/unit/agent/mcp/_doubles.py
  - src/py/tests/unit/agent/mcp/_native_doubles.py
  - src/py/tests/unit/framework/security/_security_doubles.py
files:
  - src/py/tests/_support/http.py
  - src/py/tests/unit/server/_server_doubles.py
  - src/py/tests/unit/agent/_doubles.py
  - src/py/tests/unit/agent/_cache_doubles.py
  - src/py/tests/unit/agent/a2a/_doubles.py
  - src/py/tests/unit/agent/core/_sse_doubles.py
  - src/py/tests/unit/agent/mcp/_doubles.py
  - src/py/tests/unit/agent/mcp/_native_doubles.py
  - src/py/tests/unit/framework/security/_security_doubles.py
tests:
  - src/py/tests/unit/agent/a2a/test_models.py
  - src/py/tests/unit/agent/a2a/test_push.py
  - src/py/tests/unit/agent/a2a/test_service.py
  - src/py/tests/unit/agent/a2a/test_task_cache.py
  - src/py/tests/unit/agent/bots/test_discord.py
  - src/py/tests/unit/agent/bots/test_gchat.py
  - src/py/tests/unit/agent/bots/test_router.py
  - src/py/tests/unit/agent/bots/test_slack.py
  - src/py/tests/unit/agent/classifiers/test_classifiers.py
  - src/py/tests/unit/agent/core/test_sse.py
  - src/py/tests/unit/agent/core/test_sse_cache.py
  - src/py/tests/unit/agent/mcp/core/test_http.py
  - src/py/tests/unit/agent/mcp/core/test_lifecycle.py
  - src/py/tests/unit/agent/mcp/core/test_resources.py
  - src/py/tests/unit/agent/mcp/core/test_skills.py
  - src/py/tests/unit/agent/mcp/core/test_streams.py
  - src/py/tests/unit/agent/mcp/core/test_subscriptions.py
  - src/py/tests/unit/agent/mcp/core/test_tasks.py
  - src/py/tests/unit/agent/mcp/core/test_tools.py
  - src/py/tests/unit/agent/mcp/test_auth.py
  - src/py/tests/unit/agent/mcp/test_composition_and_openapi.py
  - src/py/tests/unit/agent/mcp/test_context.py
  - src/py/tests/unit/agent/mcp/test_middleware.py
  - src/py/tests/unit/agent/mcp/test_native_mount.py
  - src/py/tests/unit/agent/mcp/test_oauth_proxy.py
  - src/py/tests/unit/agent/mcp/test_registry.py
  - src/py/tests/unit/agent/mcp/test_routes.py
  - src/py/tests/unit/agent/mcp/test_server_facade.py
  - src/py/tests/unit/agent/mcp/test_sessions.py
  - src/py/tests/unit/agent/mcp/test_tasks.py
  - src/py/tests/unit/agent/test_confirmation.py
  - src/py/tests/unit/agent/test_controller.py
  - src/py/tests/unit/agent/test_hooks.py
  - src/py/tests/unit/agent/test_plugin.py
  - src/py/tests/unit/agent/test_runtime.py
  - src/py/tests/unit/agent/test_workflow_store.py
  - src/py/tests/unit/framework/security/test_csrf.py
  - src/py/tests/unit/framework/security/test_jwt.py
  - src/py/tests/unit/framework/security/test_oidc.py
  - src/py/tests/unit/framework/security/test_plugin.py
  - src/py/tests/unit/framework/security/test_rate_limit.py
  - src/py/tests/unit/framework/security/test_security_platform_e2e.py
  - src/py/tests/unit/framework/security/test_security_platform_runtime.py
  - src/py/tests/unit/framework/security/test_token_endpoints.py
  - src/py/tests/unit/server/test_dispatch.py
  - src/py/tests/unit/server/test_dispatch_handler_spec.py
  - src/py/tests/unit/server/test_websocket_route_app.py
  - src/py/tests/unit/server/test_websocket_route_origin.py
  - src/py/tests/unit/server/test_websocket_route_security.py
  - src/py/tests/unit/server/test_worker.py
estimated_loc: 700
plan_revision: 3
plan_commit: f9db7db3
commit: 9cf1c0a4
last_verified_at: "2026-12-20T00:46:00Z"
last_verified_commit: 9cf1c0a4
verification_evidence: "ruff check/format, mypy _support/http.py, pytest 4616 passed across 50 suites"
claimed_by: null
claimed_at: null
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: server-doubles
    resource: repo:src/py/tests/unit/server/_server_doubles.py
    title: "Server dispatch and AsgiWebSocketPeer doubles (136 LOC)"
  - id: agent-doubles
    resource: repo:src/py/tests/unit/agent/_doubles.py
    title: "DummyMockModel provider double (42 LOC)"
  - id: agent-cache-doubles
    resource: repo:src/py/tests/unit/agent/_cache_doubles.py
    title: "YieldingCacheStore and CountingCacheStore doubles (64 LOC)"
  - id: a2a-doubles
    resource: repo:src/py/tests/unit/agent/a2a/_doubles.py
    title: "A2A caller, message, and AgentCard helpers (40 LOC)"
  - id: sse-doubles
    resource: repo:src/py/tests/unit/agent/core/_sse_doubles.py
    title: "SSE take, drain, and barrier thread helpers (32 LOC)"
  - id: mcp-doubles
    resource: repo:src/py/tests/unit/agent/mcp/_doubles.py
    title: "MCP JSON-RPC, session, and registry helpers (115 LOC)"
  - id: mcp-native-doubles
    resource: repo:src/py/tests/unit/agent/mcp/_native_doubles.py
    title: "NativeRoutes and stateless JSON-RPC request helpers (48 LOC)"
  - id: security-doubles
    resource: repo:src/py/tests/unit/framework/security/_security_doubles.py
    title: "Security JWT, RSA JWK, cookie, and status route helpers (50 LOC)"
tags:
  - testing
  - http
  - agent
  - security
  - test-doubles
---

# ch01:t03 — Build tests/_support/http.py and migrate server, agent, and security suites

## Objective & Scope Boundary

Merge all 8 HTTP, server, agent, MCP, A2A, SSE, and security `*_doubles.py` files (527 LOC combined)[^server-doubles][^agent-doubles][^agent-cache-doubles][^a2a-doubles][^sse-doubles][^mcp-doubles][^mcp-native-doubles][^security-doubles] into `src/py/tests/_support/http.py`. Delete all 8 legacy files and migrate all 50 caller test modules under `unit/server/`, `unit/agent/`, and `unit/framework/security/`.

Do not alter test assertions, route semantics, or unrelated tests outside the 50 listed caller modules.

## Bounded Read Manifest

- `src/py/tests/unit/server/_server_doubles.py`[^server-doubles]
- `src/py/tests/unit/agent/_doubles.py` and `src/py/tests/unit/agent/_cache_doubles.py`[^agent-doubles][^agent-cache-doubles]
- `src/py/tests/unit/agent/a2a/_doubles.py` and `src/py/tests/unit/agent/core/_sse_doubles.py`[^a2a-doubles][^sse-doubles]
- `src/py/tests/unit/agent/mcp/_doubles.py` and `src/py/tests/unit/agent/mcp/_native_doubles.py`[^mcp-doubles][^mcp-native-doubles]
- `src/py/tests/unit/framework/security/_security_doubles.py`[^security-doubles]

## Contracts & Edge Cases

- **Clean public API**: Export public, non-underscore symbols per `spec.md` (`make_request`, `dispatch_collect`, `AsgiWebSocketPeer`, `DummyMockModel`, `YieldingCacheStore`, `CountingCacheStore`, `a2a_caller`, `a2a_message`, `sample_a2a_card`, `take_stream`, `run_threads`, `drain_stream`, `stateless_mcp_request`, `post_mcp`, `rpc_payload`, `registry_tool`, `forbid_signature_calls`, `init_mcp_session`, `NativeRoutes`, `stateless_mcp_json`, `JWT_SECRET`, `JWT_FORGING_SECRET`, `JWT_ISSUER`, `JWT_CLAIMS`, `CSRF_SECRET`, `hs256_token`, `cleared_cookie_names`, `status_route`, `rsa_key_pair`).
- **Avoid private production imports**: Replace `from vertebra.framework.app import _make_handler_id` in `status_route`[^security-doubles] by locating the registered handler through `app.handler_index` matching `(method, path)` (or capturing the decorated function directly before compiling via `compile_handler_spec(respond)`). Keep `NativeRoutes` and `dispatch_collect` aligned with public `Vertebra` and `vertebra._vertebra.TestResponseSink` interfaces[^server-doubles][^mcp-native-doubles].
- **Optional dependency isolation**: `rsa_key_pair` and `hs256_token` require `pyjwt` and `cryptography`; keep imports top-level only if already unconditional dev dependencies in `pyproject.toml`, otherwise import lazily inside the helper so server/agent tests never pull crypto unnecessarily.
- **Exact behavioral parity**: Preserve `AsgiWebSocketPeer` queue/timeout behavior, `DummyMockModel` last-response clamping, `YieldingCacheStore` event-loop checkpointing, and `stateless_mcp_request` header enrichment (`Mcp-Method`, `Mcp-Name`, `_meta`).

## Test Matrix

| Area | Suites | Observable Assertion |
|---|---|---|
| Server dispatch & WS | 6 `unit/server/test_*.py` | Native batch dispatch, worker requests, and ASGI WebSocket origin/security tests pass |
| Agent, A2A, SSE, MCP | 36 `unit/agent/**/test_*.py` | Model turns, cache yielding/counting, A2A cards/push, SSE barriers, and MCP core/native/auth tests pass |
| Framework security | 8 `unit/framework/security/test_*.py` | CSRF, JWT, OIDC, rate-limit, token endpoint, and security platform E2E tests pass |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/_support/http.py src/py/tests/unit/server src/py/tests/unit/agent src/py/tests/unit/framework/security
uv run --no-sync pytest src/py/tests/unit/server/test_dispatch.py src/py/tests/unit/server/test_dispatch_handler_spec.py src/py/tests/unit/server/test_websocket_route_app.py src/py/tests/unit/server/test_websocket_route_origin.py src/py/tests/unit/server/test_websocket_route_security.py src/py/tests/unit/server/test_worker.py src/py/tests/unit/framework/security src/py/tests/unit/agent -n auto -q --tb=short
```

## Acceptance Criteria

- [ ] `src/py/tests/_support/http.py` exposes clean public exports covering all 8 consolidated modules without importing private `_make_handler_id`.
- [ ] All 8 legacy `*_doubles.py` files listed in `files:` are deleted with zero remaining references.
- [ ] All 50 migrated test modules pass under `pytest -n auto`.

[^server-doubles]: `src/py/tests/unit/server/_server_doubles.py`
[^agent-doubles]: `src/py/tests/unit/agent/_doubles.py`
[^agent-cache-doubles]: `src/py/tests/unit/agent/_cache_doubles.py`
[^a2a-doubles]: `src/py/tests/unit/agent/a2a/_doubles.py`
[^sse-doubles]: `src/py/tests/unit/agent/core/_sse_doubles.py`
[^mcp-doubles]: `src/py/tests/unit/agent/mcp/_doubles.py`
[^mcp-native-doubles]: `src/py/tests/unit/agent/mcp/_native_doubles.py`
[^security-doubles]: `src/py/tests/unit/framework/security/_security_doubles.py`
