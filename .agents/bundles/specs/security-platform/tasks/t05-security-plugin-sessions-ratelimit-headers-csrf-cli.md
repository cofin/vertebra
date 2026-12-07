---
okf_version: "0.2"
kind: task
flow_id: security-platform
task_id: t05
title: SecurityPlugin Stage 5A/5B Wiring, Auth Sessions, Shared RateLimitStore, Security Headers, CSRF 0.10.0, JWT Revocation, and vtb security CLI
state: completed
commit: a077a149
sources:
  - id: security_plugin
    path: ../../../../../src/py/vertebra/framework/security/plugin.py
  - id: sessions
    path: ../../../../../src/py/vertebra/framework/sessions.py
  - id: rate_limit
    path: ../../../../../src/py/vertebra/framework/security/rate_limit.py
  - id: jwt
    path: ../../../../../src/py/vertebra/framework/security/jwt.py
---

# t05: SecurityPlugin Stage 5A/5B Wiring, Auth Sessions, Shared RateLimitStore, Security Headers, CSRF 0.10.0, JWT Revocation, and vtb security CLI

## Scope

Wire Stage 5A and 5B into `SecurityPlugin`, sessions, rate limiting, security headers, CSRF, JWT revocation, and CLI (`#260`, `#261`, `#264`, `#265`, `#267`, `#278`)[^security_plugin][^sessions][^rate_limit][^jwt]:
- Extend `framework/sessions.py` with optional HKDF key derivation and `fallback_secrets` rotation; add `framework/security/sessions.py` (`AuthSession`, `SessionAuthentication`, `SessionBindingConfig`, `SessionStore`, `MemorySessionStore`, `KVSessionStore`, `SQLSpecSessionStore`, `SessionAuthMechanism` invoking `session.rotate_id()`).
- Extend `framework/security/rate_limit.py` with `trusted_client_key`/`forwarded_client_key`/`composite_rate_limit_key`, async `RateLimitStore` (`Memory`/`Redis`/`Valkey` Lua/`SQLSpec`/`StoreRateLimiter`), and `fail_closed=True`.
- Add `framework/security/headers.py` (`CSPMode`, `ContentSecurityPolicy`, `SecurityHeadersConfig.hardened()`, `CSPNonce`/`csp_nonce` DI, sync `before_send` hook using `Response.set_header_if_absent`/`set_header`, per-route `opt` override) and propagate `request.state["csp_nonce"]` into `framework/inertia/__init__.py`.
- Wire `JWTAuthGuard(revocation=...)` (`verify_token_async`/`verify_header_async`) and `JWKSVerifier(revocation=...)` with fail-closed 401/503 semantics.
- Upgrade `SecurityPlugin(InitPlugin, ReceiveRoutePlugin, CLIPlugin)` with route policy compilation, `CurrentUser[T]` DI, `identity_resolver`/`authorization_resolver`, policy-driven CSRF + `public(issue_csrf_cookie=True)` cookie issuance + `csrf_exempt_header_credentials` 5-condition runtime check, `request.client[0]` extraction, `vtb security routes` CLI (`src/py/vertebra/cli/security.py`), and synchronized `__all__` exports.

## Verification

- `uv run --no-sync pytest src/py/tests/unit/framework/security/ -v`

[^security_plugin]: `src/py/vertebra/framework/security/plugin.py`
[^sessions]: `src/py/vertebra/framework/sessions.py`
[^rate_limit]: `src/py/vertebra/framework/security/rate_limit.py`
[^jwt]: `src/py/vertebra/framework/security/jwt.py`
