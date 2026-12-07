---
okf_version: "0.2"
kind: task
flow_id: security-platform
task_id: t09
title: End-to-End Security Platform Integration Tests
state: completed
commit: b900610e
sources:
  - id: security_plugin
    path: ../../../../../src/py/vertebra/framework/security/plugin.py
  - id: test_client
    path: ../../../../../src/py/vertebra/testing/_client.py
---

# t09: End-to-End Security Platform Integration Tests

## Scope

Add comprehensive end-to-end integration tests exercising all Spec 4 pillars together inside `TestClient` and `AsyncTestClient`[^security_plugin][^test_client]:
- `SecureController`/`PublicController`, DI-in-Guards sharing request-scoped services/generators with handlers (allowed and rejected teardown), `CurrentUser[T]`, `AuthorizationSnapshot` + `requires_tenant_role` + `requires_assurance` + `StepUpService`.
- `public(issue_csrf_cookie=True)` cookie bootstrap + `csrf_exempt_header_credentials` hybrid bearer-vs-cookie enforcement.
- `SecurityHeadersConfig.hardened()` + per-response `csp_nonce` DI & Inertia shell injection + zero-copy `Response.set_header`.
- First-party `SessionAuthMechanism` + `ServerSideSessionConfig` + `rotate_id()`, `JWTAuthGuard` + `AccessTokenRevocationStore` (401 revoked / 503 outage), `APIKeyService`, `MFALoginService`, `OAuthAccountService`, and `WebSocketConnectTokenService`.

## Verification

- `uv run --no-sync pytest src/py/tests/unit/framework/security/test_security_platform_e2e.py -v`

[^security_plugin]: `src/py/vertebra/framework/security/plugin.py`
[^test_client]: `src/py/vertebra/testing/_client.py`
