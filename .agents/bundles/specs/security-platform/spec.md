---
okf_version: "0.2"
kind: spec
flow_id: security-platform
title: Security Platform, DI-in-Guards, First-Party Auth, and litestar-security 0.10.0 Parity
description: Delivers first-class DI-in-Guards, layered authentication policies and SecureController (#260), policy-driven CSRF with public(issue_csrf_cookie=True) and csrf_exempt_header_credentials (#261), generic Principal[UserT] and CurrentUser[T] (#262), AuthorizationSnapshot and guard combinators (#263), first-party auth sessions with HKDF and security epochs (#264), shared RateLimitStore and 19 rate-limit operation constants (#265), local accounts/MFA/API keys (#266), SecurityHeadersConfig.hardened() and csp_nonce (#267), purpose tokens/AES-GCM SecretProtector/SecurityEvent bus (#268), tenant roles/resource permissions/assurance/step-up (#269), OAuth account linking and encrypted token vault (#270), general WebSocket connect tokens and WebViewOriginPolicy.allowed_native_origins (#271), and AccessTokenRevocationStore (#278).
state: in_progress
has_chapters: false
branch: feat/security-platform
base_commit: 432fd69e
tags:
  - security
  - auth
  - di
  - guards
  - csrf
  - sessions
  - rate-limit
  - headers
  - oauth
  - websocket
sources:
  - id: security_plugin
    path: ../../../../src/py/vertebra/framework/security/plugin.py
  - id: guards
    path: ../../../../src/py/vertebra/server/_guards.py
  - id: sessions
    path: ../../../../src/py/vertebra/framework/sessions.py
  - id: oauth
    path: ../../../../src/py/vertebra/framework/auth/oauth.py
  - id: realtime_auth
    path: ../../../../src/py/vertebra/framework/realtime_auth.py
---

# Security Platform, DI-in-Guards, First-Party Auth, and litestar-security 0.10.0 Parity

## Summary

Completes Vertebra's first-party native security platform across Stages 5A, 5B, and 5C while wiring first-class DI into route and security guards and delivering full `litestar-security 0.10.0` parity without regressing zero-overhead fast paths[^security_plugin][^guards][^sessions][^oauth][^realtime_auth]:

1. **DI-in-Guards & Stage 5A (`#260`–`#263`, `#278`)**: Generic `Principal[UserT]` and `AuthorizationSnapshot` seed resolution in guards and handlers, `Route` seeded into request `DIContext`, app-only guard DI fast-path preservation, layered `AuthenticationPolicy` (`public(issue_csrf_cookie=True)`, `exclude()`, `required()`, `optional()`, `mechanism()`, `any_of`/`all_of`/`at_least`), `SecureController`/`PublicController`, `CurrentUser[T]` + `identity_resolver`, `AuthorizationSnapshot` + `authorization_resolver` + `CredentialRestrictions` + guard combinators, `AccessTokenRevocationStore` (fail-closed 401/503) on `JWTAuthGuard` and `JWKSVerifier`, and `vtb security routes` CLI.
2. **Stage 5B (`#264`, `#265`, `#267`, `0.10.0` CSRF/RateLimit/Headers)**: HKDF-SHA256 + key rotation on `ServerSideSessionConfig`, first-party `SessionStore` / `SessionAuthMechanism` / `SessionBindingConfig` / security-epoch validation (`#264`); trusted-proxy client key extractors, shared async `RateLimitStore` (`Memory`/`Redis`/`Valkey`/`SQLSpec`/`StoreRateLimiter`) with `fail_closed=True` and all 19 `litestar-security 0.10.0` rate-limit operation constants (`#265`); `SecurityHeadersConfig.hardened()`, `ContentSecurityPolicy`, per-response `csp_nonce` DI + Inertia/SSR propagation via zero-copy `Response.set_header` (`#267`); policy-driven CSRF + `public(issue_csrf_cookie=True)` + `csrf_exempt_header_credentials` (`#261`).
3. **Stage 5C (`#266`, `#268`–`#271`, `WebViewOriginPolicy.allowed_native_origins`)**: Rotatable `AESGCMSecretProtector`, `SecurityEvent` bus, `PurposeTokenCodec` + `NotificationCommand` + account flow services (`#268`); `PasswordPolicy`, `Argon2PasswordHasher`/`ScryptPasswordHasher`, pure-stdlib RFC 6238 `MFAService`/`MFALoginService`, `APIKeyService` + OpenAPI `securitySchemes` (`#266`); `ResourcePermission`, `requires_tenant_role`, `requires_assurance`, and `StepUpService` (`#269`); OAuth token retention/refresh/revoke + `OAuthAccountService` encrypted token vault (`#270`); `WebViewOriginPolicy.allowed_native_origins` and general single-use `WebSocketConnectTokenService` + ASGI WS bridge enforcement (`#271`).

## Task Checklist

- [x] [98e94ab9] [t01: PyO3 Response.set_header In-Place Header Replacement](tasks/t01-rust-response-set-header.md)
- [x] [efb65db5] [t02: Security Crypto, Events, AccessTokenRevocationStore, Rate-Limit Operations, and Step-Up Primitives](tasks/t02-security-primitives-crypto-events-revocation-operations.md)
- [x] [5db86583] [t03: Layered Auth Policies, Generic Principal, AuthorizationSnapshot, Controllers, and DI-in-Guards](tasks/t03-policy-principal-authorization-and-di-guards.md)
- [x] [ad84e8a5] [t04: WebSocket Connect Tokens, Epoch Checks, and WebViewOriginPolicy.allowed_native_origins](tasks/t04-websocket-security-and-native-origins.md)
- [x] [a077a149] [t05: SecurityPlugin Stage 5A/5B Wiring, Auth Sessions, Shared RateLimitStore, Security Headers, CSRF 0.10.0, JWT Revocation, and vtb security CLI](tasks/t05-security-plugin-sessions-ratelimit-headers-csrf-cli.md)
- [x] [c8b44952] [t06: Account Flows, Purpose Tokens, Local Password Auth, RFC 6238 TOTP MFA, and API Keys](tasks/t06-local-accounts-mfa-api-keys-and-purpose-tokens.md)
- [x] [d46c0426] [t07: OAuth Token Retention, Refresh/Revoke, Account Linking, and Encrypted Token Vault](tasks/t07-oauth-account-linking-and-token-vault.md)
- [x] [86551e6d] [t08: OpenAPI securitySchemes Emission and Auth Package Lazy Exports](tasks/t08-openapi-security-schemes-and-auth-exports.md)
- [x] [b900610e] [t09: End-to-End Security Platform Integration Tests](tasks/t09-end-to-end-security-integration-tests.md)
- [x] [09e3439b] [t10: Security User Guides, CLI Reference Sync, and Changelogs](tasks/t10-spec4-docs-and-changelog.md)

## Verification Gate

- `uv run --no-sync maturin develop --uv` (after `t01`), `gmake lint-py`, `gmake stubtest` (13/13), `gmake lint-rs`, `gmake docs`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py`
- Full Python unit suite (`uv run --no-sync pytest src/py/tests/unit -n auto --dist loadfile -q --tb=short`)
- Dual independent read-only review (`code-reviewer` + `quality-reviewer`) and remediation before archive.

[^security_plugin]: `src/py/vertebra/framework/security/plugin.py`
[^guards]: `src/py/vertebra/server/_guards.py`
[^sessions]: `src/py/vertebra/framework/sessions.py`
[^oauth]: `src/py/vertebra/framework/auth/oauth.py`
[^realtime_auth]: `src/py/vertebra/framework/realtime_auth.py`
